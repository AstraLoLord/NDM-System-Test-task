package main

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type WebService struct {
	mu           sync.RWMutex
	waitersLimit int
	QueueMap     map[string]*Queue
}

type Queue struct {
	mu          sync.Mutex
	messages    []string
	waitersChan chan string
}

func NewWebService(limit int) *WebService {
	return &WebService{
		waitersLimit: limit,
		QueueMap:     make(map[string]*Queue),
	}
}

func (w *WebService) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	queueName := strings.Trim(r.URL.Path, "/")
	if queueName == "" {
		rw.WriteHeader(http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		w.GET(rw, r, queueName)
	case http.MethodPut:
		w.PUT(rw, r, queueName)
	default:
		rw.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (w *WebService) PUT(rw http.ResponseWriter, r *http.Request, queueName string) {
	msg := r.URL.Query().Get("v")
	if msg == "" {
		rw.WriteHeader(http.StatusBadRequest)
		return
	}

	w.mu.Lock()
	queue, ok := w.QueueMap[queueName]
	if !ok {
		queue = &Queue{
			messages:    make([]string, 0),
			waitersChan: make(chan string, w.waitersLimit),
		}
		w.QueueMap[queueName] = queue
	}
	w.mu.Unlock()

	queue.mu.Lock()
	select {
	case queue.waitersChan <- msg:
	default:
		queue.messages = append(queue.messages, msg)
	}
	queue.mu.Unlock()
	rw.WriteHeader(http.StatusOK)
}

func (w *WebService) GET(rw http.ResponseWriter, r *http.Request, queueName string) {
	reqTimeout := r.URL.Query().Get("timeout")
	timeout := 0
	if reqTimeout == "" {
		timeout = 0
	} else {
		t, err := strconv.Atoi(reqTimeout)
		if err != nil {
			rw.WriteHeader(http.StatusBadRequest)
			return
		}
		timeout = t
	}

	w.mu.Lock()
	queue, ok := w.QueueMap[queueName]
	if !ok {
		if timeout == 0 {
			w.mu.Unlock()
			rw.WriteHeader(http.StatusNotFound)
			return
		}
		queue = &Queue{
			messages:    make([]string, 0),
			waitersChan: make(chan string, w.waitersLimit),
		}
		w.QueueMap[queueName] = queue
	}
	w.mu.Unlock()

	queue.mu.Lock()
	if len(queue.messages) > 0 {
		msg := queue.messages[0]
		queue.messages = queue.messages[1:]
		queue.mu.Unlock()

		rw.WriteHeader(http.StatusOK)
		rw.Write([]byte(msg))
		return
	}
	queue.mu.Unlock()

	if timeout == 0 {
		rw.WriteHeader(http.StatusNotFound)
		return
	}

	select {
	case msg := <-queue.waitersChan:
		rw.WriteHeader(http.StatusOK)
		rw.Write([]byte(msg))
		return
	case <-time.After(time.Duration(timeout) * time.Second):
		rw.WriteHeader(http.StatusNotFound)
	}
}

var (
	port          = "8080"
	waitChanLimit = 100
)

func main() {
	if len(os.Args) > 1 {
		port = os.Args[1]
	}
	service := NewWebService(waitChanLimit)

	err := http.ListenAndServe(":"+port, service)
	if err != nil {
		os.Stderr.WriteString("Server error: " + err.Error())
		os.Exit(1)
	}
}
