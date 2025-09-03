package main

import (
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	k "kafka-golang/internal/kafka"
	"kafka-golang/internal/model"
	"os"
)

const (
	topic        = "orders"
	numberOfKeys = 20
)

var addresses = []string{"localhost:9091", "localhost:9092", "localhost:9093"}

func main() {
	p, err := k.NewProducer(addresses)
	if err != nil {
		logrus.Fatal(err)
	}

	keys := generateUUIDString()

	msgCount := 1000

	fmt.Printf("Producing %d messages with random UUID\n", msgCount)

	for i := 0; i < msgCount; i++ {
		data, _ := os.ReadFile("resources/model.json")

		var msg model.Order
		json.Unmarshal(data, &msg)

		msg.OrderUID = uuid.New()
		data, _ = json.Marshal(msg)

		key := keys[i%len(keys)]

		if err = p.Produce(data, topic, key); err != nil {
			logrus.Error(err)
		}
	}

	fmt.Printf("Produce completed")
}

func generateUUIDString() [numberOfKeys]string {
	var uuids [numberOfKeys]string
	for i := 0; i < len(uuids); i++ {
		uuids[i] = uuid.NewString()
	}

	return uuids
}
