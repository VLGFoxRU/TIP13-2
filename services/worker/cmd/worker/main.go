package main

import (
    "encoding/json"
    "log"
    "os"

    amqp "github.com/rabbitmq/amqp091-go"
)

type TaskEvent struct {
    Event  string `json:"event"`
    TaskID int64  `json:"task_id"`
    TS     string `json:"ts"`
}

func main() {
    rabbitURL := os.Getenv("RABBIT_URL")
    if rabbitURL == "" {
        rabbitURL = "amqp://guest:guest@localhost:5672/"
    }
    queueName := os.Getenv("QUEUE_NAME")
    if queueName == "" {
        queueName = "task_events"
    }

    conn, err := amqp.Dial(rabbitURL)
    if err != nil {
        log.Fatalf("Failed to connect to RabbitMQ: %v", err)
    }
    defer conn.Close()

    ch, err := conn.Channel()
    if err != nil {
        log.Fatalf("Failed to open channel: %v", err)
    }
    defer ch.Close()

    // Объявляем очередь (durable)
    _, err = ch.QueueDeclare(
        queueName,
        true,  // durable
        false, // autoDelete
        false, // exclusive
        false, // noWait
        nil,
    )
    if err != nil {
        log.Fatalf("Failed to declare queue: %v", err)
    }

    // Prefetch = 1 (одно неподтверждённое сообщение)
    err = ch.Qos(1, 0, false)
    if err != nil {
        log.Fatalf("Failed to set QoS: %v", err)
    }

    msgs, err := ch.Consume(
        queueName,
        "",    // consumer tag
        false, // autoAck (false - ручное подтверждение)
        false, // exclusive
        false, // noLocal
        false, // noWait
        nil,   // args
    )
    if err != nil {
        log.Fatalf("Failed to register consumer: %v", err)
    }

    log.Println("Worker started. Waiting for messages...")
    for msg := range msgs {
        var ev TaskEvent
        if err := json.Unmarshal(msg.Body, &ev); err != nil {
            log.Printf("Invalid message: %v", err)
            msg.Nack(false, false) // отказ от обработки, не переотправлять
            continue
        }
        log.Printf("Received event=%s task_id=%d ts=%s", ev.Event, ev.TaskID, ev.TS)
        // Подтверждаем успешную обработку
        if err := msg.Ack(false); err != nil {
            log.Printf("Failed to ack: %v", err)
        }
    }
}