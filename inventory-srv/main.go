package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

type OrderCreatedEvent struct {
	OrderId   string `json:"order_id"`
	ProductId string `json:"product_id"`
	Quantity  int32  `json:"quantity"`
	Status    string `json:"status"`
}

type InventoryProcessedEvent struct {
	OrderId   string `json:"order_id"`
	ProductId string `json:"product_id"`
	Quantity  int32  `json:"quantity"`
	Status    string `json:"status"`
}

func main() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"127.0.0.1:9092"},
		Topic:    "orders",
		GroupID:  "inventory-service",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})
	defer r.Close()

	w := &kafka.Writer{
		Addr:     kafka.TCP("127.0.0.1:9092"),
		Topic:    "inventory-events",
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	fmt.Println("Inventory Service started and listening to Kafka events...")

	ctx := context.Background()
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			log.Printf("Error reading message: %v", err)
			break
		}

		var event OrderCreatedEvent
		err = json.Unmarshal(m.Value, &event)
		if err != nil {
			log.Printf("Error decoding JSON: %v", err)
			if err := r.CommitMessages(ctx, m); err != nil {
				log.Printf("Error committing invalid message: %v", err)
				break
			}
			continue
		}

		log.Printf("Processing Order: %s | Product: %s | Quantity: %d", event.OrderId, event.ProductId, event.Quantity)

		processedEvent := InventoryProcessedEvent{
			OrderId:   event.OrderId,
			ProductId: event.ProductId,
			Quantity:  event.Quantity,
			Status:    "APPROVED",
		}
		eventBytes, err := json.Marshal(processedEvent)
		if err != nil {
			log.Printf("Error encoding inventory event: %v", err)
			break
		}

		if err := w.WriteMessages(ctx, kafka.Message{
			Key:   []byte(event.OrderId),
			Value: eventBytes,
		}); err != nil {
			log.Printf("Error sending inventory event: %v", err)
			break
		}

		if err := r.CommitMessages(ctx, m); err != nil {
			log.Printf("Error committing order event: %v", err)
			break
		}

		log.Printf("-> Inventory status '%s' sent for %s!", processedEvent.Status, event.OrderId)
	}
}
