
package main

import (
    "errors"
    "fmt"
    "sync"
    "time"
)

var (
    ErrQueueFull = errors.New("queue is full")
    ErrClosed    = errors.New("pool is closed")
    ErrNilTask   = errors.New("task is nil")
)

type Task func()

type Pool struct {
    jobs   chan Task
    wg     sync.WaitGroup
    mu     sync.Mutex
    closed bool
}

// Создаём пул с N воркерами и очередью на M задач.
func NewPool(n, m int) (*Pool, error) {
    if n <= 0 || m < 0 {
        return nil, errors.New("invalid pool size")
    }

    p := &Pool{
        jobs: make(chan Task, m),
    }

    p.wg.Add(n)

    for i := 0; i < n; i++ {
        go p.worker()
    }

    return p, nil
}

// Воркер постоянно получает задачи из канала.
func (p *Pool) worker() {
    defer p.wg.Done()

    for task := range p.jobs {
        task()
    }
}

// Пытаемся добавить задачу в очередь.
func (p *Pool) Submit(task Task) error {
    if task == nil {
        return ErrNilTask
    }

    p.mu.Lock()
    defer p.mu.Unlock()

    if p.closed {
        return ErrClosed
    }

    select {
    case p.jobs <- task:
        return nil
    default:
        return ErrQueueFull
    }
}

// Завершаем приём задач и ждём уже принятые.
func (p *Pool) Shutdown() {
    p.mu.Lock()

    if !p.closed {
        p.closed = true
        close(p.jobs)
    }

    p.mu.Unlock()

    p.wg.Wait()
}

func main() {
    const (
        workers   = 2
        queueSize = 3
    )

    pool, err := NewPool(workers, queueSize)
    if err != nil {
        fmt.Println("Error:", err)
        return
    }

    // Эти задачи будут ждать сигнала release.
    started := make(chan struct{}, workers)
    release := make(chan struct{})

    for i := 1; i <= workers; i++ {
        id := i

        err := pool.Submit(func() {
            fmt.Println("Running:", id)
            started <- struct{}{}
            <-release
            fmt.Println("Finished:", id)
        })

        if err != nil {
            fmt.Println("Submit error:", err)
        }
    }

    // Ждём, пока оба воркера займутся задачами.
    for i := 0; i < workers; i++ {
        <-started
    }

    // Заполняем очередь тремя задачами.
    for i := 3; i <= 5; i++ {
        id := i

        err := pool.Submit(func() {
            fmt.Println("Processing:", id)
            time.Sleep(100 * time.Millisecond)
        })

        if err != nil {
            fmt.Println("Submit error:", err)
        }
    }

    // Очередь заполнена, шестая задача не войдёт.
    err = pool.Submit(func() {
        fmt.Println("Task 6")
    })

    if err != nil {
        fmt.Println("Task 6:", err)
    }

    // Разрешаем первым двум задачам закончиться.
    close(release)

    // Ждём выполнения всех принятых задач.
    pool.Shutdown()

    fmt.Println("All tasks completed")
}
