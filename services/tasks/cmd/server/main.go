package main

import (
	"context"
	"log"
	"net/http"

	"example.com/pz9-redis-cache/internal/cache"
	"example.com/pz9-redis-cache/internal/config"
	"example.com/pz9-redis-cache/internal/httpapi"
	"example.com/pz9-redis-cache/internal/service"
	"example.com/pz9-redis-cache/internal/task"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	cfg := config.New()

	repo := task.NewRepo()
	redisClient := cache.NewRedisClient(cfg)

	if err := cache.Ping(context.Background(), redisClient); err != nil {
		log.Println("warning: redis is unavailable at startup:", err)
	}

	// Подключение к RabbitMQ
	var amqpChan *amqp.Channel
	rabbitURL := "amqp://guest:guest@localhost:5672/"
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Println("WARNING: cannot connect to RabbitMQ:", err)
	} else {
		defer conn.Close()
		ch, err := conn.Channel()
		if err != nil {
			log.Println("WARNING: cannot open RabbitMQ channel:", err)
		} else {
			amqpChan = ch
			
		}
	}
	queueName := "task_events"

	taskService := service.NewTaskService(repo, redisClient, cfg, amqpChan, queueName)
	handler := httpapi.NewHandler(taskService)

	mux := http.NewServeMux()

	// Обработчик списка задач 
	mux.HandleFunc("/v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		log.Printf("Request: %s %s", r.Method, r.URL.Path)
		switch r.Method {
		case http.MethodGet:
			handler.GetTasksList(w, r)
		case http.MethodPost:
			handler.CreateTask(w, r)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// Обработчик для операций с конкретной задачей
	mux.HandleFunc("/v1/tasks/", func(w http.ResponseWriter, r *http.Request) {
		// Если путь равен "/v1/tasks/" (запрос без ID) – 404
		if r.URL.Path == "/v1/tasks/" {
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodGet:
			handler.GetTaskByID(w, r)
		case http.MethodPatch:
			handler.PatchTask(w, r)
		case http.MethodDelete:
			handler.DeleteTask(w, r)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	log.Println("server started on :8082")
	if err := http.ListenAndServe(":8082", mux); err != nil {
		log.Fatal(err)
	}
}
