package service

import (
	"CorporateSecurityManagement/pkg/logger"
	"sync"
)

type workerPool interface{
	Submit(task func())
	SubmitWait(task func())
	Stop()
	StopWait()
}

type WorkerPool struct {
    stop chan struct{}
    stopWait chan struct{}
	taskChannel chan func()
	wg sync.WaitGroup
	mu sync.RWMutex
	numWorkers int
	log *logger.SlogLogger
	isClosed bool
}

// Конструктор - создает пул с указанным количеством воркеров
func NewWorkerPool(numberOfWorkers, sizeQueue int, log *logger.SlogLogger) *WorkerPool {
	workerPool := &WorkerPool{stopWait:make(chan struct{}), stop:make(chan struct{}), taskChannel:make(chan func(), sizeQueue), numWorkers:numberOfWorkers, log:log}
	workerPool.StartWorkers()
	return workerPool
}

func (wp *WorkerPool) StartWorkers(){
	for i:=range wp.numWorkers{
		wp.wg.Add(1)
		wp.log.Info("worker is running, his number", i)
		go wp.Run()
	}
}

func (wp *WorkerPool) Run(){
	defer wp.wg.Done()

	for {
		select{
		case task, ok := <-wp.taskChannel:
			if ok{
				task()
			}
		case <-wp.stop:
			return
		case <-wp.stopWait:
			for task := range wp.taskChannel{
				task()
			}
			return
		}
	}
}

// Submit - добавить задачу в воркер пул (асинхронно)
func (wp *WorkerPool) Submit(task func()) {
	if wp.isClosed{
		wp.log.Info("can't add new tasks to queue")
		return 
	}
	wp.mu.Lock()
	defer wp.mu.Unlock()
	
	select{
	case wp.taskChannel<-task:
		wp.log.Debug("task was added to queue")
	default:
		wp.log.Info("task wasn't added to queue")
	}
}

// SubmitWait - добавить задачу и дождаться ее выполнения (синхронно)
func (wp *WorkerPool) SubmitWait(task func()) {
	if task == nil{
		return
	}

	task()
	wp.log.Info("task is done(sync)")
}

// Stop - остановить пул, дождаться только текущих выполняемых задач
func (wp *WorkerPool) Stop() {
    wp.mu.Lock()
	if wp.isClosed{
		wp.mu.Unlock()
		return
	}
	defer wp.mu.Unlock()
	wp.isClosed = true
	close(wp.stop)

	wp.log.Info("func Stop")
	wp.wg.Wait()

}

// StopWait - остановить пул, дождаться ВСЕХ задач (включая те, что в очереди)
func (wp *WorkerPool) StopWait() {
	wp.mu.Lock()
	if wp.isClosed{
		wp.mu.Unlock()
		return
	}
	defer wp.mu.Unlock()
	wp.isClosed = true
	close(wp.stopWait)
	close(wp.taskChannel)
	wp.log.Info("func StopWait")


	wp.wg.Wait()

	
}