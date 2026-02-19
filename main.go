package main

import (
	"fmt"
	"log"
	"net/http"
	"os" //
	"sync"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type Hub struct {
	clients   map[*websocket.Conn]bool
	broadcast chan []byte
	mutex     sync.Mutex
}

var myHub = Hub{
	clients:   make(map[*websocket.Conn]bool),
	broadcast: make(chan []byte),
}

func handleMessages() {
	for {
		msg := <-myHub.broadcast
		myHub.mutex.Lock()
		for client := range myHub.clients {
			if err := client.WriteMessage(websocket.TextMessage, msg); err != nil {
				client.Close()
				delete(myHub.clients, client)
			}
		}
		myHub.mutex.Unlock()
	}
}

func handleConnections(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println(err)
		return
	}
	defer ws.Close()

	myHub.mutex.Lock()
	myHub.clients[ws] = true
	myHub.mutex.Unlock()

	for {
		_, p, err := ws.ReadMessage()
		if err != nil {
			myHub.mutex.Lock()
			delete(myHub.clients, ws)
			myHub.mutex.Unlock()
			break
		}
		myHub.broadcast <- p
	}
}

func main() {
	go handleMessages()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "login.html")
	})

	http.HandleFunc("/dashboard", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "index.html")
	})

	http.HandleFunc("/ws", handleConnections)

	// Render sets a PORT environment variable. We must use it.
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080" // Fallback for your local computer
	}

	fmt.Printf("Server starting on port %s\n", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
