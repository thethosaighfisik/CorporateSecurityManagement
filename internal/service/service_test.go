package service

import (
	"sync"
	"testing"
	"time"

	"CorporateSecurityManagement/pkg/logger"

)

var log *logger.SlogLogger = logger.NewSlogLogger("prod")

func TestNewWorkerPool(t *testing.T) {
	workerPool := NewWorkerPool(3, 3, log)
	if workerPool == nil {
		t.Error("NewWorkerPool returned nil")
	}
}

func TestSubmitTask(t *testing.T) {
	workerPool := NewWorkerPool(2, 5, log)
	defer workerPool.Stop()

	var mu sync.Mutex
	var counter int

	workerPool.Submit(func() {
		mu.Lock()
		counter++
		mu.Unlock()
	})

	

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	if counter != 1 {
		t.Errorf("Expected counter = 1, got %d", counter)
	}
	mu.Unlock()
}


func TestSubmitWait(t *testing.T) {
	workerPool := NewWorkerPool(1, 5, log)
	defer workerPool.Stop()

	start := time.Now()
	var executed bool

	workerPool.SubmitWait(func() {
		time.Sleep(100 * time.Millisecond)
		executed = true
	})

	duration := time.Since(start)

	if !executed {
		t.Error("Task was not executed")
	}

	if duration < 100*time.Millisecond {
		t.Error("SubmitWait should block until completion")
	}
}

//


func TestStopWait_AllTasks(t *testing.T) {
	workerPool := NewWorkerPool(2, 5, log)

	var executed []int
	var mu sync.Mutex

	for i := 1; i <= 4; i++ {
		taskID := i
		workerPool.Submit(func() {
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			executed = append(executed, taskID)
			mu.Unlock()
		})
	}

	workerPool.StopWait() 

	mu.Lock()
	if len(executed) != 4 {
		t.Errorf("StopWait should complete all tasks, got %v", executed)
	}
	mu.Unlock()
}

func TestQueueFull(t *testing.T) {
	workerPool := NewWorkerPool(1, 1, log)
	defer workerPool.Stop()

	blocker := make(chan struct{})
	workerPool.Submit(func() {
		<-blocker
	})

	workerPool.Submit(func() {})

	workerPool.Submit(func() {})
	

	close(blocker)
}

func TestSubmitAfterStop(t *testing.T) {
	workerPool := NewWorkerPool(1, 1, log)
	workerPool.Stop()

	workerPool.Submit(func() {})
	
}

func TestConcurrentSubmission(t *testing.T) {
	workerPool := NewWorkerPool(5, 10, log)
	defer workerPool.StopWait()

	var wg sync.WaitGroup
	var mu sync.Mutex
	var count int

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			workerPool.Submit(func() {
				mu.Lock()
				count++
				mu.Unlock()
			})
		}()
	}

	wg.Wait()
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	if count != 20 {
		t.Errorf("Expected 20 tasks, got %d", count)
	}
	mu.Unlock()
}