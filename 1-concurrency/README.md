**Concurrency in Go** using best practices, especially leveraging **goroutines** and **channels**, and introducing the `sync` package for advanced control.

## 🚀 Go Concurrency Tutorial: Goroutines, Channels, and `sync`

Go was designed with concurrency in mind, making it easy to write programs that do many things simultaneously. We'll focus on the mantra: **"Do not communicate by sharing memory; instead, share memory by communicating."**

---

### 1\. Fundamentals: Goroutines and the `go` Keyword

A **goroutine** is a lightweight, independently executing function that runs concurrently with others. It's much cheaper than an operating system thread.

#### **Core Concept**

To start a function as a goroutine, simply prepend the call with the `go` keyword.

```go
package main

import (
	"fmt"
	"time"
)

func worker(id int) {
	fmt.Printf("Worker %d starting...\n", id)
	time.Sleep(time.Second) // Simulate a heavy task
	fmt.Printf("Worker %d finished.\n", id)
}

func main() {
	go worker(1) // Starts worker 1 concurrently

	// The main function is also a goroutine. If it exits, all other goroutines stop.
	// We need to pause the main goroutine to allow others to finish.
	time.Sleep(2 * time.Second)
	fmt.Println("Main function finished.")
}
```

#### **Best Practice:** Use `sync.WaitGroup` for Orchestration

Instead of using arbitrary `time.Sleep()`, which is a terrible practice for production code, we use a **`sync.WaitGroup`** to wait for a collection of goroutines to finish.

| Method           | Description                                                                                      |
| :--------------- | :----------------------------------------------------------------------------------------------- |
| `Add(delta int)` | Increases the counter by `delta`. Should be called _before_ starting the goroutines.             |
| `Done()`         | Decrements the counter. Should be called by the goroutine when it finishes (often with `defer`). |
| `Wait()`         | Blocks the calling goroutine until the counter is zero.                                          |

```go
// Improved Worker Example using sync.WaitGroup

package main

import (
	"fmt"
	"sync"
	"time"
)

func worker(id int, wg *sync.WaitGroup) {
	defer wg.Done() // Decrements the counter when the function exits

	fmt.Printf("Worker %d starting...\n", id)
	time.Sleep(500 * time.Millisecond) // Simulate work
	fmt.Printf("Worker %d finished.\n", id)
}

func main() {
	var wg sync.WaitGroup
	numWorkers := 5

	for i := 1; i <= numWorkers; i++ {
		wg.Add(1) // Increment the counter for each worker
		go worker(i, &wg)
	}

	wg.Wait() // Block until all wg.Done() calls have been made
	fmt.Println("All workers completed their tasks.")
}
```

---

### 💡 Exercise 1: Parallel Computation 💡

**Goal:** Calculate the sum of squares for numbers 1 to 10 by splitting the task between two goroutines.

1.  Create a function `squareSum(start, end int, result *int, wg *sync.WaitGroup)` that calculates $\sum_{i=\text{start}}^{\text{end}} i^2$ and stores the result in the `result` pointer.
2.  Start one goroutine for numbers 1 to 5 and another for 6 to 10.
3.  Use a `sync.WaitGroup` to wait for both.
4.  **HINT:** Since both goroutines are writing to the _same_ memory location (`result`), this introduces a **race condition**\! For this exercise, use a **`sync.Mutex`** to protect the write operation within the `squareSum` function. (A **Mutex** is a mechanism for shared memory access.)

<!-- end list -->

```go
// Exercise 1 Skeleton - Fill in the blanks!

package main

import (
	"fmt"
	"sync"
)

// Global Mutex to protect the totalSum variable
var mutex sync.Mutex

func squareSum(start, end int, totalSum *int, wg *sync.WaitGroup) {
	defer wg.Done()

	localSum := 0
	for i := start; i <= end; i++ {
		localSum += i * i
	}

	// 🚨 CRITICAL SECTION: Protect the write operation
	// 🔒 Acquire lock
	// TODO: Add mutex.Lock() here
	// *totalSum += localSum
	// 🔓 Release lock
	// TODO: Add mutex.Unlock() here
}

func main() {
	var wg sync.WaitGroup
	totalSum := 0

	// Part 1: 1^2 + 2^2 + ... + 5^2
	wg.Add(1)
	go squareSum(1, 5, &totalSum, &wg)

	// Part 2: 6^2 + 7^2 + ... + 10^2
	wg.Add(1)
	go squareSum(6, 10, &totalSum, &wg)

	wg.Wait()
	fmt.Printf("The total sum of squares (1 to 10) is: %d\n", totalSum) // Expected: 385
}
```

---

### 2\. The Power of Communication: Channels

**Channels** are the preferred way to handle communication between goroutines. They act as pipes through which typed values can be sent and received.

#### **Core Concepts**

1.  **Creation:** `ch := make(chan dataType)`
2.  **Sending:** `ch <- value` (Sends `value` into the channel `ch`)
3.  **Receiving:** `result := <-ch` (Receives a value from `ch` and assigns it to `result`)

#### **Unbuffered Channels (Default)**

An unbuffered channel requires **both the sender and receiver to be ready** for the communication to occur. This is known as **synchronous communication**.

```go
package main

import "fmt"

func ping(ch chan string) {
	fmt.Println("Ping goroutine starting...")
	ch <- "ping" // Blocks until a receiver is ready
	fmt.Println("Ping sent.")
}

func main() {
	messages := make(chan string) // Unbuffered channel
	go ping(messages)

	// Receiver is ready. The value is transferred from sender to receiver.
	msg := <-messages
	fmt.Println("Received:", msg)
}
```

#### **Buffered Channels**

A buffered channel has a capacity. Sending to it will only block if the buffer is full. Receiving will only block if the buffer is empty.

```go
package main

import "fmt"

func main() {
	// Buffered channel with capacity 2
	buffer := make(chan int, 2)

	buffer <- 1 // Does not block
	fmt.Println("Sent 1")
	buffer <- 2 // Does not block
	fmt.Println("Sent 2")

	// The next send would block, as the buffer is full (capacity 2).

	fmt.Println("Received:", <-buffer) // Receives 1
	fmt.Println("Received:", <-buffer) // Receives 2
}
```

#### **Best Practice:** Closing Channels and the `range` Loop

When a sender is finished, they should `close(ch)` the channel. Receivers can then use the `range` loop to read values until the channel is closed.

```go
func sender(ch chan string) {
	ch <- "Hello"
	ch <- "World"
	close(ch) // Important: Signifies no more values will be sent
}

func main() {
	messages := make(chan string)
	go sender(messages)

	// 'range' loops automatically until the channel is closed
	for msg := range messages {
		fmt.Println("Received:", msg)
	}
}
```

---

### 💡 Exercise 2: Pipeline with Channels 💡

**Goal:** Create a processing pipeline where one goroutine generates data, and another processes it.

1.  Create an unbuffered channel `nums` of type `int`.
2.  Create a goroutine **`generator`** that sends the numbers $1, 2, 3, 4, 5$ into `nums`, then closes the channel.
3.  In the main function, use a `range` loop to receive the numbers from `nums`.
4.  For each received number $n$, print its cube ($n^3$).

<!-- end list -->

```go
// Exercise 2 Skeleton - Fill in the blanks!

package main

import "fmt"

// generator sends numbers 1 to 5 and closes the channel
func generator(ch chan int) {
	// TODO: Send 1, 2, 3, 4, 5 to the channel ch
	// TODO: Close the channel ch
}

func main() {
	// TODO: Create an unbuffered channel 'nums' of type int
	// TODO: Start the generator goroutine

	// Use a range loop to receive all values and print their cubes
	// for n := range nums {
	// 	cube := n * n * n
	// 	fmt.Printf("%d cubed is %d\n", n, cube)
	// }
}
```

---

### 3\. Advanced Concurrency: `select` and Context

The **`select`** statement is used to wait on multiple channel operations (send or receive). It's crucial for non-blocking operations and timeouts.

#### **Core Concept: The `select` Statement**

`select` blocks until one of its cases is ready to proceed. If multiple are ready, it chooses one randomly.

```go
package main

import (
	"fmt"
	"time"
)

func main() {
	ch1 := make(chan string)
	ch2 := make(chan string)

	go func() {
		time.Sleep(1 * time.Second)
		ch1 <- "one"
	}()
	go func() {
		time.Sleep(500 * time.Millisecond)
		ch2 <- "two"
	}()

	// Wait for 2 messages
	for i := 0; i < 2; i++ {
		select {
		case msg1 := <-ch1:
			fmt.Println("Received:", msg1)
		case msg2 := <-ch2:
			fmt.Println("Received:", msg2) // This will fire first (shorter sleep)
		case <-time.After(2 * time.Second):
			// Timeout case: provides a deadline
			fmt.Println("Timeout!")
		}
	}
}
```

#### **Best Practice: Cancellation and `context`**

For robust, long-running services, we don't just use `time.After`. We use the **`context`** package to handle request-scoped values, deadlines, and **cancellation signals**.

If a user hits "Cancel" or a timeout occurs, you need a way to tell your goroutines to stop gracefully.

```go
package main

import (
	"context"
	"fmt"
	"time"
)

func longRunningTask(ctx context.Context, name string) {
	for i := 1; i <= 5; i++ {
		select {
		case <-time.After(500 * time.Millisecond):
			fmt.Printf("%s: Working... step %d\n", name, i)
		case <-ctx.Done(): // Checks for the cancellation signal
			fmt.Printf("%s: Received cancellation signal. Shutting down.\n", name)
			return // Exit the goroutine
		}
	}
}

func main() {
	// Create a context that will cancel after 2 seconds
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel() // Best practice: Release resources when done

	go longRunningTask(ctx, "Data Processor")

	time.Sleep(3 * time.Second) // Main function waits long enough for timeout
	fmt.Println("Main: Task complete or cancelled by timeout.")
}
```

---

### 💡 Exercise 3: Cancellation with `select` and `context` 💡

**Goal:** Start a worker that runs for 5 seconds, but stop it early after 2 seconds using `context`.

1.  In `main`, create a parent `context.Context` and a `cancel` function using `context.WithCancel(context.Background())`.
2.  Start a goroutine with the `task` function, passing the context.
3.  Inside `task`, use a `for` loop and a `select` statement to:
    a. Wait for 1 second (`time.After(1 * time.Second)`), then print "Working..."
    b. Check the `<-ctx.Done()` channel. If the signal is received, print "Task cancelled\!" and `return`.
4.  In `main`, wait for 2 seconds, and then call the `cancel()` function to trigger the cancellation.

<!-- end list -->

```go
// Exercise 3 Skeleton - Fill in the blanks!

package main

import (
	"context"
	"fmt"
	"time"
)

func task(ctx context.Context) {
	// Simulate 5 work steps
	for i := 1; i <= 5; i++ {
		select {
		// Wait for 1 second
		// TODO: Add case for time.After(1 * time.Second) and print "Working..."

		// Check for cancellation
		// TODO: Add case for <-ctx.Done() and print "Task cancelled!" then return
		}
	}
}

func main() {
	// 1. Create a cancellable context
	// ctx, cancel := context.WithCancel(context.Background())
	// defer cancel() // Ensure cancellation is called on main exit

	// 2. Start the task
	// go task(ctx)

	// 3. Wait for 2 seconds, then cancel the task
	// time.Sleep(2 * time.Second)
	// TODO: Call the cancel() function here

	// time.Sleep(500 * time.Millisecond) // Give time for the print to happen
	fmt.Println("Main function exiting.")
}
```

Good luck, and feel free to ask if you need the solutions\! Mastering these patterns—**Goroutines for parallelism**, **Channels for communication**, **`sync` for synchronization**, and **`context` for cancellation**—is the key to writing idiomatic and high-performance Go programs.
