package main

import (
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type waiter struct {
	messageCh          chan string
	hasMessageAssigned bool
}

type queue struct {
	messages         []string
	waitingConsumers []*waiter
}

type broker struct {
	mutex        sync.Mutex
	queuesByName map[string]*queue
}

func newBroker() *broker {
	return &broker{queuesByName: make(map[string]*queue)}
}

func (b *broker) getOrCreateQueue(queueName string) *queue {
	queueData := b.queuesByName[queueName]
	if queueData == nil {
		queueData = &queue{}
		b.queuesByName[queueName] = queueData
	}
	return queueData
}

func (b *broker) put(queueName, message string) {
	b.mutex.Lock()
	queueData := b.getOrCreateQueue(queueName)
	if len(queueData.waitingConsumers) > 0 {
		consumer := queueData.waitingConsumers[0]
		queueData.waitingConsumers = queueData.waitingConsumers[1:]
		consumer.hasMessageAssigned = true
		b.mutex.Unlock()
		consumer.messageCh <- message
		return
	}
	queueData.messages = append(queueData.messages, message)
	b.mutex.Unlock()
}

func (b *broker) get(queueName string) (string, bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	queueData := b.getOrCreateQueue(queueName)
	if len(queueData.messages) == 0 {
		return "", false
	}
	message := queueData.messages[0]
	queueData.messages = queueData.messages[1:]
	return message, true
}

func (b *broker) wait(queueName string, timeout time.Duration) (string, bool) {
	b.mutex.Lock()
	queueData := b.getOrCreateQueue(queueName)
	if len(queueData.messages) > 0 {
		message := queueData.messages[0]
		queueData.messages = queueData.messages[1:]
		b.mutex.Unlock()
		return message, true
	}
	consumer := &waiter{messageCh: make(chan string, 1)}
	queueData.waitingConsumers = append(queueData.waitingConsumers, consumer)
	b.mutex.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case message := <-consumer.messageCh:
		return message, true
	case <-timer.C:
		b.mutex.Lock()
		if consumer.hasMessageAssigned {
			b.mutex.Unlock()
			message := <-consumer.messageCh
			return message, true
		}
		queueData := b.getOrCreateQueue(queueName)
		for i := range queueData.waitingConsumers {
			if queueData.waitingConsumers[i] == consumer {
				queueData.waitingConsumers = append(queueData.waitingConsumers[:i], queueData.waitingConsumers[i+1:]...)
				break
			}
		}
		b.mutex.Unlock()
		return "", false
	}
}

func queueNameFromPath(path string) string {
	return strings.TrimPrefix(path, "/")
}

func main() {
	if len(os.Args) != 2 || os.Args[1] == "" {
		log.Fatal("usage: go run main.go <port>")
	}

	b := newBroker()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		queueName := queueNameFromPath(r.URL.Path)
		if queueName == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		switch r.Method {
		case http.MethodPut:
			messageValues, hasMessageParam := r.URL.Query()["v"]
			if !hasMessageParam {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			message := ""
			if len(messageValues) > 0 {
				message = messageValues[0]
			}
			b.put(queueName, message)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			timeoutRaw := r.URL.Query().Get("timeout")
			if timeoutRaw == "" {
				message, ok := b.get(queueName)
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_, _ = w.Write([]byte(message))
				return
			}

			sec, err := strconv.Atoi(timeoutRaw)
			if err != nil || sec < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			message, ok := b.wait(queueName, time.Duration(sec)*time.Second)
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(message))
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	log.Fatal(http.ListenAndServe(":"+os.Args[1], nil))
}
