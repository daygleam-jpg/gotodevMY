
package main

import (
    "fmt"
    "sync"
    "time"
)

const (
    workerCount = 3
    jobCount    = 10
)

func worker(
    id int,
    jobs <-chan int,
    results chan<- int,
    wg *sync.WaitGroup,
) {
    defer wg.Done()

    for num := range jobs {
        fmt.Printf("Worker %d received: %d\n", id, num)

        time.Sleep(500 * time.Millisecond)

        result := num * num
        results <- result
    }
}

func main() {
    var wg sync.WaitGroup

    jobs := make(chan int)
    results := make(chan int, jobCount)

    for i := 1; i <= workerCount; i++ {
        wg.Add(1)
        go worker(i, jobs, results, &wg)
    }

    for i := 1; i <= jobCount; i++ {
        jobs <- i
    }

    close(jobs)

    wg.Wait()
    close(results)

    for result := range results {
        fmt.Println("Result:", result)
    }
}
