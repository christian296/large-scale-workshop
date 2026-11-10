package common

import (
	"fmt"
	"log"
	"net"
	"os"
	//"time"
	"github.com/cenkalti/backoff/v4"

	"github.com/pebbe/zmq4"
	"github.com/sibaazab/large-scale-workshop.git/Config"
	RegistryServiceClient "github.com/sibaazab/large-scale-workshop.git/services/registry-service/client"
	. "github.com/sibaazab/large-scale-workshop.git/utils"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v2"
)

func startgRPC() (listeningAddress string, grpcServer *grpc.Server, startListening func(), assignedPort int) {
	lis, err := net.Listen("tcp", ":0")
	assignedPort = lis.Addr().(*net.TCPAddr).Port
	//lis, err := net.Listen("tcp", fmt.Sprintf(":%v", listenPort))
	if err != nil {
		Logger.Fatalf("failed to listen(ServiceBase): %v", err)
	}

	listeningAddress = lis.Addr().String()
	grpcServer = grpc.NewServer()
	startListening = func() {
		if err := grpcServer.Serve(lis); err != nil {
			Logger.Fatalf("failed to serve: %v", err)
		}
	}
	return
}

func LoadRegistryAddresses() []string {
	configFile := os.Args[1]
	configData, err := os.ReadFile(configFile)
	if err != nil {
		log.Fatalf("error reading registry yaml file: %v", err)
		os.Exit(2)
	}
	var config Config.RegistryServiceConfig
	err = yaml.Unmarshal(configData, &config) // parses YAML
	if err != nil {
		log.Fatalf("error unmarshaling registry addresses data: %v", err)
		os.Exit(3)
	}
	if len(config.RegistryAddresses) <= 0 {
		log.Fatalf("registry addresses yaml file does not include any enteries")
		os.Exit(4)
	}

	return config.RegistryAddresses
}

func registerAddress(serviceName string, registryAddresses []string, listeningAddress string) (unregister func()) {
	registryClient := RegistryServiceClient.NewRegistryServiceClient(registryAddresses)
	log.Printf("--------------------------------------------------------------------registerAddress serviceName=%v", serviceName)
	log.Printf("registerAddress registryAddresses=%v", registryAddresses)
	log.Printf("registerAddress listeningAddress=%v", listeningAddress)

	operation := func() error {
		err := registryClient.Register(serviceName, listeningAddress)
		if err != nil {
			log.Printf("Retrying registration for service %v: %v", serviceName, err)
			return err
		}
		return nil
	}

	err := backoff.Retry(operation, backoff.NewExponentialBackOff())
	if err != nil {
		Logger.Fatalf("Failed to register to registry service: %v", err)
	}

	return func() {
		registryClient.Unregister(serviceName, listeningAddress)
	}
}

func StartCache(serviceName string, grpcListenPort int, bindgRPCToService func(grpc.ServiceRegistrar)) (startListening func(), unregister func(), portNum int) {
	listeningAddressNonAsync, grpcServer, startListening, port := startgRPC()
	bindgRPCToService(grpcServer)
	unregisterFunc := registerAddress(serviceName, LoadRegistryAddresses(), listeningAddressNonAsync)

	return startListening, unregisterFunc, port
}

func Start(
	serviceName string,
	grpcListenPort int,
	bindgRPCToService func(grpc.ServiceRegistrar),
	messageHandler func(method string, parameters []byte) (response proto.Message, err error),
) (
	startListening func(),
	unregister func(),
	portNum int,
	listeningAddressNonAsync string,
) {

	// Start the synchronous gRPC server
	listeningAddressNonAsync, grpcServer, startListening, port := startgRPC()

	// Start the asynchronous ZeroMQ server
	startMQ, listeningAddressAsync := bindMQToService(
		0,
		messageHandler,
	)

	// Bind the service implementation to the gRPC server
	bindgRPCToService(grpcServer)

	// Register the normal synchronous gRPC service
	unregisterFuncNonAsync := registerAddress(
		serviceName,
		LoadRegistryAddresses(),
		listeningAddressNonAsync,
	)

	// Register the ZeroMQ version under a separate service name
	unregisterFuncAsync := registerAddress(
		serviceName+"MQ",
		LoadRegistryAddresses(),
		listeningAddressAsync,
	)

	// Start the ZeroMQ listener in the background
	go func() {
		if unregisterFuncAsync != nil {
			defer unregisterFuncAsync()
		}

		if startMQ != nil {
			startMQ()
		}
	}()

	return startListening,
		unregisterFuncNonAsync,
		port,
		listeningAddressNonAsync
}

func bindMQToService(
	listenPort int,
	messageHandler func(method string, parameters []byte) (response proto.Message, err error),
) (
	startMQ func(),
	listeningAddress string,
) {

	// Create ZeroMQ REP socket
	socket, err := zmq4.NewSocket(zmq4.REP)
	if err != nil {
		Logger.Fatalf("Failed to create a new zmq socket: %v", err)
	}

	// Choose listening address
	if listenPort == 0 {
		listeningAddress = "tcp://127.0.0.1:*"
	} else {
		listeningAddress = fmt.Sprintf("tcp://127.0.0.1:%v", listenPort)
	}

	// Bind socket
	err = socket.Bind(listeningAddress)
	if err != nil {
		Logger.Fatalf("Failed to bind a zmq socket: %v", err)
	}

	// Get the real endpoint in case a random port was chosen
	listeningAddress, err = socket.GetLastEndpoint()
	if err != nil {
		Logger.Fatalf("Failed to get listening address of zmq socket: %v", err)
	}

	// Blocking MQ listener
	startMQ = func() {
		for {
			// Receive request
			data, readErr := socket.RecvBytes(0)
			if readErr != nil {
				Logger.Printf(
					"Failed to receive bytes from MQ socket: %v\n",
					readErr,
				)
				continue
			}

			if len(data) == 0 {
				continue
			}

			Logger.Printf("data len: %v\n", len(data))

			// Worker goroutine processes the request.
			// This keeps the structure required by the workshop PDF.
			responseChan := make(chan *ReturnValue, 1)

			go func(data []byte) {
				responseMessage := &ReturnValue{}

				// Decode CallParameters
				callParams := &CallParameters{}

				unmarshalErr := proto.Unmarshal(data, callParams)
				if unmarshalErr != nil {
					Logger.Printf(
						"Failed to unmarshal data: %v\n",
						unmarshalErr,
					)

					responseMessage.Error = unmarshalErr.Error()
					responseChan <- responseMessage
					return
				}

				// Dispatch request to TestService messageHandler
				handlerRes, handlerErr := messageHandler(
					callParams.Method,
					callParams.Data,
				)

				if handlerErr != nil {
					Logger.Printf(
						"Error in messageHandler: %v\n",
						handlerErr,
					)

					responseMessage.Error = handlerErr.Error()
				}

				// Serialize the response protobuf
				if handlerRes != nil {
					marshalData, marshalErr := proto.Marshal(handlerRes)

					if marshalErr != nil {
						Logger.Printf(
							"Failed to marshal response: %v\n",
							marshalErr,
						)

						responseMessage.Error = marshalErr.Error()
					} else {
						responseMessage.Data = marshalData
					}
				}

				// Return processed response to the ZeroMQ listener
				responseChan <- responseMessage
			}(data)

			// Wait for the goroutine to finish processing
			responseMessage := <-responseChan

			// REP socket must SEND before receiving the next request
			sendErr := sendResponse(socket, responseMessage)
			if sendErr != nil {
				Logger.Printf(
					"Failed to send response: %v\n",
					sendErr,
				)
			}
		}
	}

	return startMQ, listeningAddress
}

// Helper function to send a response through the socket
func sendResponse(socket *zmq4.Socket, responseMessage *ReturnValue) error {
	res, err := proto.Marshal(responseMessage)
	if err != nil {
		Logger.Printf("Failed to marshal responseMessage: %v\n", err)
		return err
	}

	if _, err := socket.SendBytes(res, 0); err != nil {
		Logger.Printf("Failed to send responseMessage: %v\n", err)
		return err
	}

	return nil
}
