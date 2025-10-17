## 💥 Go Concurrency: Mastering Channel Pitfalls

Channels are powerful, but improper use can easily lead to program hangs (deadlocks) or resource exhaustion (leaks). The key is understanding when a channel operation (send or receive) will **block**.

### 1\. The Dreaded Pitfall: Deadlocks

A **deadlock** occurs when a group of goroutines are permanently blocked, waiting for each other to proceed. When using channels, the most common form is a single goroutine blocking forever on an operation that will never complete.

#### 1.1. Deadlock Example: Sender/Receiver Not Ready

**Rule:** An **unbuffered channel** requires both a sender and a receiver to be ready at the exact same moment. If one is ready and the other isn't, the ready goroutine **blocks**.

```go
package main

import "fmt"

func main() {
	ch := make(chan string) // Unbuffered channel

	// ❌ DEADLOCK 1: Single goroutine trying to send and receive
	// The send blocks immediately, waiting for a receiver.
	// Since the main goroutine is blocked, the receive line is never reached.
	// ch <- "Hello" // If uncommented, this causes a deadlock.

	// ❌ DEADLOCK 2: Receiver blocks because sender hasn't started yet
	// If the line below is uncommented *without* a goroutine sending, it blocks.
	// <-ch

	// If a goroutine is used, but the main function doesn't wait (e.g., no time.Sleep
	// or sync.WaitGroup), the main goroutine exits, killing the sender.

	// Correct usage: Put one side in a separate goroutine
	go func() {
		ch <- "Hello"
	}()
	fmt.Println(<-ch) // Receive unblocks the sender.
}
```

**Fatal Error Message:** `fatal error: all goroutines are asleep - deadlock!`

#### 1.2. Deadlock Example: Sending on a Closed Channel

**Rule:** You can receive from a closed channel until all values are consumed, but you **cannot send** to a closed channel.

```go
package main

import "fmt"

func main() {
	ch := make(chan int, 1) // Buffered channel for quick demonstration

	close(ch)

	// ❌ PANIC: Sending on a closed channel
	// ch <- 10 // If uncommented, this panics at runtime.

	// Receiving from a closed channel is fine:
	val, ok := <-ch
	fmt.Printf("Received: %d, Channel open: %t\n", val, ok) // Output: 0, false
}
```

**Fatal Error Message:** `panic: send on closed channel`

---

### 2\. Subtle Pitfall: Goroutine Leaks

A **goroutine leak** occurs when a goroutine is started but never exits, resulting in wasted memory and CPU cycles. Since goroutines are lightweight, a small leak can go unnoticed until the application is under heavy load.

#### 2.1. Leak Example: Unused Channel Sender

If a sender goroutine blocks trying to send a value on an unbuffered channel, and the receiver never runs or has already exited, the sender will block forever, and the goroutine will never be collected by the garbage collector.

```go
package main

import (
	"fmt"
	"time"
)

// This function will leak if 'ch' is unbuffered and 'main' doesn't receive.
func leakySender(ch chan int) {
	fmt.Println("Leaky sender starting...")

	// This send operation will block forever if there is no receiver.
	// The goroutine is now leaked!
	ch <- 1

	fmt.Println("Leaky sender finished.") // This line is never reached.
}

func main() {
	ch := make(chan int) // Unbuffered channel

	go leakySender(ch)

	// Main goroutine exits after 100ms, killing the process, but in a long-running
	// server, this would cause the 'leakySender' goroutine to hang indefinitely.
	time.Sleep(100 * time.Millisecond)
	fmt.Println("Main finished, leaky goroutine still running (blocked).")
}
```

**Best Practice:** Always ensure every send operation has a corresponding receiver and vice-versa, especially for unbuffered channels. Use **`select` with a `default` or `context`** to prevent indefinite blocking in production code.

---

### 3\. Advanced Pitfall: Accidental Serial Execution

Concurrency doesn't guarantee parallelism, but channel use can sometimes accidentally **serialize** execution, defeating the purpose of using goroutines.

#### 3.1. Serialization Example: Over-relying on Unbuffered Channels

If you have a pipeline of three stages (A, B, C) connected by unbuffered channels, the entire pipeline is effectively forced into a sequential pace, as each stage must wait for the next stage to be ready to receive.

```go
// Imagine three functions:
func StageA(chB chan int) { /*... send to chB ...*/ }
func StageB(chB, chC chan int) { /*... receive from chB, send to chC ...*/ }
func StageC(chC chan int) { /*... receive from chC ...*/ }

// If chB and chC are unbuffered, StageA cannot complete its send until StageC
// has completed its receive. The execution flow is synchronized.
```

**Best Practice:** Use **buffered channels** between pipeline stages when the production rate and consumption rate are slightly mismatched. This allows producers to get ahead of consumers up to the buffer limit, introducing true non-blocking concurrency.

```go
// Use a buffer size that matches expected burst capacity or latency difference
chB := make(chan int, 100)
chC := make(chan int, 100)
```

---

### 💡 Exercise: Preventing Deadlocks and Leaks 💡

**Goal:** Modify the following code to prevent a deadlock and a goroutine leak using proper channel techniques.

The code currently has two issues:

1.  The `processor` goroutine leaks because it tries to send a confirmation on an unbuffered channel (`done`) after the main function has exited the `select` block.
2.  The `reader` goroutine will deadlock if it tries to send more messages than the buffer size, but the main receiver has already finished.

#### **Task 1: Fix the `processor` Leak**

Modify the `main` function to ensure the `done` channel is received from or use a buffered channel for `done`.

#### **Task 2: Fix the `reader` Deadlock**

Ensure the `reader` gracefully exits if the channel is closed by the main function after it's done processing.

```go
package main

import (
	"fmt"
	"time"
	"sync"
)

// Global WaitGroup for orchestration
var wg sync.WaitGroup

// This goroutine has a leak risk if 'done' is unbuffered and not received.
func processor(data chan string, done chan bool) {
	defer wg.Done()

	for msg := range data {
		fmt.Println("Processing:", msg)
		time.Sleep(1 * time.Millisecond) // Simulate work
	}

	// ❌ LEAK/DEADLOCK RISK: This blocks forever if main isn't waiting to receive.
	done <- true
}

// This goroutine has a deadlock risk if the buffer fills up and no one is reading.
func reader(data chan string) {
	defer wg.Done()

	// Send 5 messages, but channel buffer is only 2
	for i := 1; i <= 5; i++ {
		msg := fmt.Sprintf("Message %d", i)

		// ❌ DEADLOCK RISK: If data is unbuffered or the buffer is full and main is slow.
		data <- msg
		fmt.Println("Sent:", msg)
	}
	close(data) // Signal the processor to finish
}

func main() {
	// FIX 1: Change buffer size to prevent immediate blocking/deadlock in reader
	// data := make(chan string, 2) // Start with buffer size 2

	// FIX 2: Change done channel to buffered to prevent leak (or ensure a receiver)
	// done := make(chan bool) // Change to buffered channel, size 1

	wg.Add(2)
	// go reader(data)
	// go processor(data, done)

	// In production, you wouldn't just use sleep, but we use it here
	// to demonstrate the main goroutine exiting early.

	// Wait for the processor to send the 'done' signal.
	// <-done

	wg.Wait()
	fmt.Println("Program finished successfully.")
}
```
