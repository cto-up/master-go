**Race Conditions** and how to use the **`sync` package, particularly `sync.Mutex` and `sync.RWMutex`**, to implement safe, concurrent state management in Go.

---

## 🔒 Go Concurrency: Mastering Race Conditions and Locks

Race conditions are common pitfalls in concurrent programming. They occur when two or more goroutines try to access and modify the same shared data simultaneously, and the final outcome depends on the non-deterministic order of execution.

### 1\. Understanding the Race Condition

The classic example is an increment operation, which is _not_ atomic (it's actually three operations):

1.  Read the current value (e.g., `value = 10`)
2.  Calculate the new value (e.g., `new_value = 10 + 1`)
3.  Write the new value (e.g., `value = 11`)

If two goroutines try to increment a variable starting at $0$:

| Time | Goroutine A        | Goroutine B        | Shared Counter      |
| :--- | :----------------- | :----------------- | :------------------ |
| T1   | Read `Counter` (0) |                    | 0                   |
| T2   | Calculate (1)      |                    | 0                   |
| T3   |                    | Read `Counter` (0) | 0                   |
| T4   |                    | Calculate (1)      | 0                   |
| T5   | Write (1)          |                    | 1                   |
| T6   |                    | Write (1)          | **1 (Incorrect\!)** |

The final value should be 2, but due to the interleaving, it becomes 1. This is a **race condition**.

#### **Best Practice: Use the Race Detector**

Go provides a built-in tool to detect these bugs. You should **always** run your concurrent code with this flag during development:

```bash
go run -race your_file.go
# OR
go test -race ./...
```

---

### 2\. The Solution: Mutual Exclusion with `sync.Mutex`

A **Mutex (Mutual Exclusion)** is a synchronisation primitive that ensures only one goroutine can access a specific piece of shared memory at any given time.

| Method     | Description                                                                                                                       |
| :--------- | :-------------------------------------------------------------------------------------------------------------------------------- |
| `Lock()`   | Acquires the lock. If the lock is already held by another goroutine, the calling goroutine **blocks** until the lock is released. |
| `Unlock()` | Releases the lock. This must be called by the goroutine that holds the lock.                                                      |

#### **Implementation Example**

We use a struct to hold the shared data and the mutex, ensuring they are logically grouped.

```go
package main

import (
	"fmt"
	"sync"
)

// SafeCounter holds the value and the Mutex to protect it.
type SafeCounter struct {
	v   int // The shared data
	mux sync.Mutex // The lock for protection
}

// Inc increments the counter safely.
func (c *SafeCounter) Inc() {
	c.mux.Lock() // 🔒 Acquire the lock
	defer c.mux.Unlock() // 🔓 Release the lock when the function exits (best practice)
	c.v++
}

// Value returns the current value.
func (c *SafeCounter) Value() int {
	// Reads should also be protected to ensure data consistency
	c.mux.Lock()
	defer c.mux.Unlock()
	return c.v
}

func main() {
	c := SafeCounter{v: 0}
	var wg sync.WaitGroup

	// Start 1000 goroutines, each incrementing 100 times
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.Inc()
			}
		}()
	}

	wg.Wait()
	fmt.Println("Final Counter Value:", c.Value()) // Expected: 100000
}
```

---

### 💡 Exercise 1: Fixing the Race Condition 💡

**Goal:** Correct the race condition in the provided code to ensure the final balance is calculated correctly.

1.  Identify the shared resource (the `balance` variable).
2.  Add a `sync.Mutex` to the `BankAccount` struct.
3.  Implement `Lock()` and `Unlock()` calls using `defer` to protect the critical section (the balance modification) in the `Deposit` function.

<!-- end list -->

```go
// Exercise 1 Skeleton - Fill in the blanks!

package main

import (
	"fmt"
	"sync"
	"time"
)

type BankAccount struct {
	balance int
	// TODO: Add a Mutex here (sync.Mutex)
}

func (b *BankAccount) Deposit(amount int, wg *sync.WaitGroup) {
	defer wg.Done()

	// TODO: Acquire the lock (b.mutex.Lock())
	// TODO: Use defer to release the lock

	// CRITICAL SECTION
	currentBalance := b.balance
	time.Sleep(1 * time.Millisecond) // Simulate delay, increasing race risk
	b.balance = currentBalance + amount
}

func main() {
	account := BankAccount{balance: 0}
	var wg sync.WaitGroup

	numDeposits := 100
	depositAmount := 10

	for i := 0; i < numDeposits; i++ {
		wg.Add(1)
		go account.Deposit(depositAmount, &wg)
	}

	wg.Wait()
	fmt.Printf("Expected Final Balance: %d\n", numDeposits*depositAmount) // Expected: 1000
	fmt.Printf("Actual Final Balance: %d\n", account.balance) // Should equal Expected
}
```

---

### 3\. Optimizing Reads: `sync.RWMutex`

When a resource is read much more frequently than it is written to, a standard `sync.Mutex` is inefficient because it serializes _all_ access, even concurrent reads.

A **Read/Write Mutex (`sync.RWMutex`)** allows:

1.  **Multiple Readers** to access the resource concurrently.
2.  **Only One Writer** to access the resource.
3.  A Writer **blocks** all Readers and other Writers.

| Method      | Purpose                                                                       |
| :---------- | :---------------------------------------------------------------------------- |
| `RLock()`   | Acquires a **read lock**. Multiple readers can hold this lock simultaneously. |
| `RUnlock()` | Releases a **read lock**.                                                     |
| `Lock()`    | Acquires a **write lock**. Blocks all other readers and writers.              |
| `Unlock()`  | Releases a **write lock**.                                                    |

#### **Implementation Example (RWMutex)**

```go
package main

import (
	"fmt"
	"sync"
	"time"
)

type Config struct {
	data map[string]string
	rwmu sync.RWMutex // RWMutex for optimized read access
}

func (c *Config) Get(key string) string {
	c.rwmu.RLock() // 🔓 Acquire Read Lock (allows concurrent readers)
	defer c.rwmu.RUnlock()
	return c.data[key]
}

func (c *Config) Set(key, value string) {
	c.rwmu.Lock() // 🔒 Acquire Write Lock (blocks all others: readers and writers)
	defer c.rwmu.Unlock()
	c.data[key] = value
}

func main() {
	config := Config{
		data: map[string]string{"version": "1.0", "env": "prod"},
	}

	var wg sync.WaitGroup

	// Reader Goroutines (many allowed concurrently)
	for i := 1; i <= 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			time.Sleep(10 * time.Millisecond) // Ensure overlap
			fmt.Printf("Reader %d: Version is %s\n", id, config.Get("version"))
		}(i)
	}

	// Writer Goroutine (only one allowed at a time, blocks readers)
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond)
		fmt.Println("Writer: Updating version...")
		config.Set("version", "2.0")
	}()

	wg.Wait()
	fmt.Printf("Final Version: %s\n", config.Get("version"))
}
```

---

### 💡 Exercise 2: Implementing RWMutex 💡

**Goal:** Implement `sync.RWMutex` for a shared cache to allow concurrent reads while ensuring safe updates.

1.  Add a `sync.RWMutex` to the `Cache` struct.
2.  In the `Get` method, use `RLock()` and `RUnlock()` (via `defer`).
3.  In the `Set` method, use `Lock()` and `Unlock()` (via `defer`).

<!-- end list -->

```go
// Exercise 2 Skeleton - Fill in the blanks!

package main

import (
	"fmt"
	"sync"
	"time"
)

type Cache struct {
	data map[string]int
	// TODO: Add a Read/Write Mutex here (sync.RWMutex)
}

func (c *Cache) Get(key string) int {
	// TODO: Acquire RLock
	defer func() {
		// TODO: Release RLock
	}()
	time.Sleep(1 * time.Millisecond) // Simulate read latency
	return c.data[key]
}

func (c *Cache) Set(key string, value int) {
	// TODO: Acquire Write Lock
	defer func() {
		// TODO: Release Write Lock
	}()
	time.Sleep(2 * time.Millisecond) // Simulate write latency
	c.data[key] = value
}

func main() {
	cache := Cache{data: make(map[string]int)}
	var wg sync.WaitGroup

	// 1. Initial Set
	cache.Set("counter", 100)

	// 2. Start concurrent readers and one writer
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// Should read 100 initially, then 500 after the writer
			fmt.Printf("Reader %d: Counter value is %d\n", id, cache.Get("counter"))
		}(i)
	}

	// Single writer
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond) // Wait for some readers to start
		cache.Set("counter", 500)
		fmt.Println("Writer: Counter updated to 500.")
	}()

	wg.Wait()
}
```

By completing these exercises, you'll gain practical experience in identifying shared resources and choosing the correct locking mechanism (`Mutex` for shared modification, `RWMutex` for read-heavy resources) to implement safe, concurrent state in Go. Remember the core philosophy: **Protect all shared, mutable state.**
