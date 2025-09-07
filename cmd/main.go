package main

import (
	"CorporateSecurityManagement/pkg/logger"
	"CorporateSecurityManagement/internal/service"

)

const (
	PROD = "prod"
	NUMWORKERS = 4
	SIZEQUEUE = 16
)

func main(){
	log := logger.NewSlogLogger(PROD)

	workerPool := service.NewWorkerPool(NUMWORKERS, SIZEQUEUE, log)

	workerPool.Submit(func() {
        log.Info("Асинхронная задача")
    })
    
    workerPool.SubmitWait(func() {
        log.Info("Синхронная задача")
    })
    
    // workerPool.StopWait()

	workerPool.Stop()
}