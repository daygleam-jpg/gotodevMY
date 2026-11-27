
package main

import (
    "context"
    "fmt"
    "time"
)

// Исходная unpredictableFunc() int64
// определена отдельно.

func predictableFunc(ctx context.Context) (int64, error) {
    resultCh := make(chan int64, 1)

    go func() {
        result := unpredictableFunc()
        resultCh <- result
    }()

    select {
    case result := <-resultCh:
        return result, nil

    case <-ctx.Done():
        return 0, ctx.Err()
    }
}

func main() {
    ctx, cancel := context.WithTimeout(
        context.Background(),
        2*time.Second,
    )
    defer cancel()

    start := time.Now()

    result, err := predictableFunc(ctx)

    fmt.Println("Execution time:", time.Since(start))

    if err != nil {
        fmt.Println("Error:", err)
        return
    }

    fmt.Println("Result:", result)
}
