package RegistryServiceServant

import (
	//"context"
	"log"
	"strings"
	"time"

	//"net"
	"fmt"
	"sync"

	//"time"
	common "github.com/sibaazab/large-scale-workshop.git/services/common"
	"github.com/sibaazab/large-scale-workshop.git/utils"

	//registeryService "github.com/sibaazab/large-scale-workshop.git/services/registry-service/service"
	//Chord "github.com/sibaazab/large-scale-workshop.git/output/dht"
	dht "github.com/sibaazab/large-scale-workshop.git/services/registry-service/servant/dht"
)

type RegistryServiceServant struct {
	mu sync.Mutex
	//services map[string]map[string]int
}

var r *RegistryServiceServant
var isAliveCheck map[string]int

// var chord *Chord.Chord
var chord *dht.Chord

func init() {
	r = &RegistryServiceServant{}
	isAliveCheck = make(map[string]int)
}

// func init() {
// 	r = &RegistryServiceServant{services: make(map[string]map[string]int)}
// 	log.Printf("map initialized- registery service")
// }

func CreateChord(basePort, listenPort int) error {
	var err error

	address := fmt.Sprintf(":%v", listenPort)
	baseAddress := fmt.Sprintf(":%v", basePort)

	if listenPort == basePort {
		// Create a new Chord ring
		chord, err = dht.NewChord(address, 1099)
		if err != nil {
			return fmt.Errorf("failed to create Chord ring: %w", err)
		}
		utils.Logger.Printf("Chord ring created on %s", address)
	} else {
		// Join an existing Chord ring
		chord, err = dht.JoinChord(address, baseAddress, 1099)
		if err != nil {
			return fmt.Errorf("failed to join Chord ring at %s: %w", baseAddress, err)
		}
		utils.Logger.Printf("Joined Chord ring on %s via %s", address, baseAddress)
	}

	return nil
}
func Register(serviceName string, address string) error {

	CheckIfKeyInKeys(serviceName)

	res, err := chord.Get(serviceName)
	if err != nil {
		return err
	}

	addresses := strings.Split(res, ",")

	if res == "" {
		addresses = []string{}
	}

	addresses = append(addresses, address)

	err = chord.Set(
		serviceName,
		strings.Join(addresses, ","),
	)

	if err != nil {
		utils.Logger.Printf(
			"Failed to register service %v on address %v\n",
			serviceName,
			address,
		)

		return err
	}

	return nil
}

func Unregister(serviceName string, address string) error {
	r.mu.Lock()         // Lock the mutex before modifying shared resources
	defer r.mu.Unlock() // Ensure the mutex is unlocked when the function exits

	res, err := chord.Get(serviceName)
	if err != nil {
		return err
	}
	log.Printf("unrigester port =%v", address)
	// Decode the result directly
	addresses := strings.Split(res, ",")
	if len(addresses) == 0 {
		return nil
	}

	// Find and remove the address
	for i, addr := range addresses {
		if addr == address {
			addresses = append(addresses[:i], addresses[i+1:]...)
			break
		}
	}
	// Update the entry in the DHT, retaining an empty value when no nodes remain.
	if len(addresses) == 0 {
		err = chord.Set(serviceName, "")
		if err != nil {
			utils.Logger.Printf("Failed to clear service %v: %v", serviceName, err)
		} else {
			log.Printf("service has no registered nodes = %v", serviceName)
		}
	} else {
		err = chord.Set(serviceName, strings.Join(addresses, ","))
	}

	return err
}

func Discover(serviceName string) []string {
	res, err := chord.Get(serviceName)
	if err != nil {
		utils.Logger.Printf("Failed to discover services for %s: %v", serviceName, err)
		return []string{}
	}

	if res == "" {
		return []string{}
	}
	addresses := strings.Split(res, ",")

	return addresses
}

func CheckIsAlive() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for range ticker.C {

		utils.Logger.Printf("Started IsAlive check\n")
		CheckAllNodesStatus()

	}
}
func CheckIfKeyInKeys(key string) {

	keys, err := chord.GetAllKeys()

	if err != nil {
		utils.Logger.Printf(
			"Failed to get all keys: %v\n",
			err,
		)
		return
	}

	for _, k := range keys {
		if k == key {
			return
		}
	}

	err = chord.Set(key, "")

	if err != nil {
		utils.Logger.Printf(
			"Failed to set key %v: %v\n",
			key,
			err,
		)
	}
}

// func CheckIfKeyInKeys(key string) {
// 	log.Printf("we are in checkifkeyinkeys=")
// 	if chord == nil {
// 		log.Printf("----------------!!! the chord in banic!!!!!")
// 	}
// 	keys, err := chord.GetAllKeys()
// 	log.Printf("we are in checkifkeyinkeys= %v", keys)
// 	if err != nil {
// 		utils.Logger.Printf("Failed to get all keys: %v\n", err)
// 		return
// 	}
// 	if contains(keys, key) {
// 		return
// 	}
// 	if err := chord.Set(key, ""); err != nil {
// 		utils.Logger.Printf("Failed to set key %v: %v\n", key, err)
// 	}
// }

// func contains(slice []string, item string) bool {
// 	for _, v := range slice {
// 		if v == item {
// 			return true
// 		}
// 	}
// 	return false
// }

func DeleteByValue(slice []string, x ...string) []string {
	var result []string
	for _, v := range slice {
		delete := false
		for _, del := range x {
			if v == del {
				delete = true
				break
			}
		}
		if !delete {
			result = append(result, v)
		}
	}
	return result
}

func CheckAllNodesStatus() {
	r.mu.Lock()         // Lock the mutex before modifying shared resources
	defer r.mu.Unlock() // Ensure the mutex is unlocked when the function exits

	log.Printf("-------------------seg- CheckAllNodesStatus in ????????????????")
	services, err := chord.GetAllKeys()

	if err != nil {
		utils.Logger.Printf("Failed to get all keys: %v\n", err)
		return
	}

	for _, service := range services {
		if strings.HasSuffix(service, "MQ") {
			continue
		}

		nodes, err := chord.Get(service)
		if err != nil {
			utils.Logger.Printf("Failed to get nodes for service %v: %v\n", service, err)
			continue
		}

		var nodesArr []string
		if nodes != "" {
			nodesArr = strings.Split(nodes, ",")
		}

		if len(nodesArr) == 0 {
			continue
		}

		nodesToDelete := []string{}

		for _, nodeAddr := range nodesArr {
			client := common.NewCacheServiceBase(nodeAddr)
			prevFailures := isAliveCheck[nodeAddr]
			isAlive, err := client.IsAlive(service)
			if err != nil || !isAlive {
				utils.Logger.Printf("Node %v of service %v is not alive.\n", nodeAddr, service)
				prevFailures++
			} else {
				prevFailures = 0
			}

			isAliveCheck[nodeAddr] = prevFailures

			if prevFailures >= 2 {
				nodesToDelete = append(nodesToDelete, nodeAddr)
			}
		}

		if len(nodesToDelete) > 0 {
			updateNodes(service, nodesArr, nodesToDelete)
		}
	}
}

func updateNodes(service string, nodesArr []string, nodesToDelete []string) {
	nodesArr = DeleteByValue(nodesArr, nodesToDelete...)
	if len(nodesArr) == 0 {
		if err := chord.Set(service, ""); err != nil {
			utils.Logger.Printf("Failed to clear service %v: %v\n", service, err)
		}
	} else {
		nodesStr := strings.Join(nodesArr, ",")
		if err := chord.Set(service, nodesStr); err != nil {
			utils.Logger.Printf("Failed to update service %v with nodes %v: %v\n", service, nodesArr, err)
		}
	}
	utils.Logger.Printf("Service %v has the following nodes: %v\n", service, nodesArr)
}
