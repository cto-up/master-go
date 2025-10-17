**Efficient I/O, External API Integration (gRPC), and State Management (FSM with Mutex).**

---

## 1\. Zero-Copy I/O and Buffering Efficiency 💾

The goal here is to move data between sources (LiveKit tracks) and destinations (AI Service) with minimal overhead.

### Core Concept: The `io.TeeReader`

The `io.TeeReader` is a powerful tool for broadcasting or logging streams. It wraps a reader and, whenever a read operation occurs, simultaneously copies the read data to a specified writer without needing a second, explicit copy operation.

### Tutorial: Streaming and Teeing Audio Data

We'll simulate an incoming LiveKit audio stream and use `io.TeeReader` to simultaneously log the audio and forward it to a processor.

```go
package main

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
)

// Simulate an incoming LiveKit audio track (io.Reader)
func simulatedLiveKitTrack() io.Reader {
	// 4 chunks of 10 bytes each
	return bytes.NewReader([]byte("Chunk10000Chunk20000Chunk30000Chunk40000"))
}

// simulateAIStream is the destination (io.Writer) for the AI service.
type simulateAIStream struct {
	TotalBytes int
}

func (s *simulateAIStream) Write(p []byte) (n int, err error) {
	// Simulate the AI service processing the chunk
	s.TotalBytes += len(p)
	return len(p), nil
}

func main() {
	incomingTrack := simulatedLiveKitTrack()
	aiServiceWriter := &simulateAIStream{}

	// Create a log buffer to capture the streamed data
	logBuffer := &bytes.Buffer{}

	// 1. Create a TeeReader: Data read from incomingTrack is simultaneously written to logBuffer.
	// The TeeReader itself is then passed to io.Copy as the source.
	tee := io.TeeReader(incomingTrack, logBuffer)

	// 2. Use io.Copy for efficient block-level transfer from tee (source) to aiServiceWriter (destination).
	// The data flows: incomingTrack -> tee -> (logBuffer & aiServiceWriter)
	n, err := io.Copy(aiServiceWriter, tee)
	if err != nil {
		log.Fatalf("Copy failed: %v", err)
	}

	fmt.Printf("Total bytes copied: %d\n", n)
	fmt.Printf("AI Service received: %d bytes\n", aiServiceWriter.TotalBytes)
	fmt.Printf("Log Buffer captured: %s\n", logBuffer.String())
}
```

---

### 💡 Exercise 1: Implementing a Chunk Reader 💡

**Goal:** Process the audio stream in fixed-size chunks, which is essential for AI services that require data frames (e.g., 20ms of audio).

1.  Use the `simulatedLiveKitTrack` from the tutorial.
2.  Wrap the reader with a **`bufio.Reader`** for efficient reading.
3.  Use a **fixed-size buffer (`chunkSize = 10`)** and a `for` loop to read data into the buffer using the reader's `Read()` method until `io.EOF`.
4.  Print the chunk size and content.

<!-- end list -->

```go
// Exercise 1 Skeleton - Fill in the blanks!

package main

import (
	"bytes"
	"fmt"
	"io"
)

func simulatedLiveKitTrack() io.Reader {
	// 4 chunks of 10 bytes each
	return bytes.NewReader([]byte("Chunk10000Chunk20000Chunk30000Chunk40000"))
}

func main() {
	incomingTrack := simulatedLiveKitTrack()
	chunkSize := 10

	// 1. TODO: Create a bufio.Reader wrapper for the incomingTrack
	// reader :=

	// 2. Create the fixed-size buffer
	chunk := make([]byte, chunkSize)

	fmt.Println("Starting chunked reading...")
	for {
		// 3. TODO: Read into the chunk buffer. Handle the number of bytes read (n) and error (err).
		// n, err :=

		if err == io.EOF {
			break
		}
		if err != nil {
			fmt.Printf("Read error: %v\n", err)
			break
		}

		// 4. Print the actual data read
		fmt.Printf("Read %d bytes: %s\n", n, string(chunk[:n]))
	}
	fmt.Println("Chunked reading finished.")
}
```

---

## 2\. External API Integration: gRPC Streaming 🌐

For real-time services like ASR (Automatic Speech Recognition) or live translation, **gRPC bi-directional streaming** is the industry standard. It allows you to send audio continuously while receiving transcription results simultaneously over a single connection.

### Core Concept: Bi-directional gRPC Streaming

In a typical ASR scenario:

- **Client (your orchestrator):** Sends a stream of audio frames (requests) to the server.
- **Server (AI service):** Sends a stream of transcription results (responses) back to the client.

### Tutorial: Simulating a Streaming Client

Since setting up a full gRPC server is complex, we will focus on the **client-side channel orchestration** required to manage the stream.

```go
package main

import (
	"context"
	"fmt"
	"time"
)

// --- Simulated gRPC/Protocol Structures ---

// ASRRequest represents an audio chunk being sent to the AI.
type ASRRequest struct{ Chunk []byte }
// ASRResponse represents a transcription result from the AI.
type ASRResponse struct{ Text string }

// SimulatedASRClientStream mimics the bi-directional stream handle (e.g., ASRService_StreamClient).
type SimulatedASRClientStream struct {
	// Channels for communication between the client logic and the I/O goroutines
	RequestChan chan *ASRRequest
	ResponseChan chan *ASRResponse
}

func (s *SimulatedASRClientStream) Send(req *ASRRequest) error {
	s.RequestChan <- req
	return nil
}

func (s *SimulatedASRClientStream) Recv() (*ASRResponse, error) {
	resp := <-s.ResponseChan
	return resp, nil
}

// startStreamProcessor simulates the concurrent process managing the gRPC connection.
func startStreamProcessor(ctx context.Context, stream *SimulatedASRClientStream) {
	go func() {
		defer close(stream.RequestChan)
		defer close(stream.ResponseChan)

		// 1. Request Sender (Simulated Audio Sender)
		for i := 1; i <= 3; i++ {
			select {
			case <-ctx.Done():
				fmt.Println("\n[Processor] Context cancelled. Stopping sender.")
				return
			case req := <-stream.RequestChan:
				fmt.Printf("[Processor] Received audio: %s... Fwd to AI\n", req.Chunk)

				// 2. Simulated AI Response (Sending transcription back)
				time.Sleep(50 * time.Millisecond)
				stream.ResponseChan <- &ASRResponse{Text: fmt.Sprintf("Result %d", i)}
			}
		}
	}()
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Initialize the simulated stream
	stream := &SimulatedASRClientStream{
		RequestChan: make(chan *ASRRequest),
		ResponseChan: make(chan *ASRResponse),
	}

	startStreamProcessor(ctx, stream)

	// 2. Client Loop: Send audio and receive results concurrently

	// Goroutine for receiving results
	go func() {
		for i := 1; i <= 3; i++ {
			resp, _ := stream.Recv()
			fmt.Printf("[Main Receiver] ASR Result: %s\n", resp.Text)
		}
	}()

	// Goroutine for sending audio
	for i := 1; i <= 3; i++ {
		stream.Send(&ASRRequest{Chunk: []byte(fmt.Sprintf("Audio %d", i))})
		time.Sleep(10 * time.Millisecond)
	}

	time.Sleep(500 * time.Millisecond) // Wait for completion
	fmt.Println("Main finished.")
}
```

---

### 💡 Exercise 2: Implementing Context Timeout 💡

**Goal:** Enforce a timeout on the overall AI processing request to prevent indefinite blocking if the AI service is slow.

1.  In `main`, create a `context` with a **100ms timeout** around the block of code that sends audio and receives results.
2.  Modify the main receiver goroutine to use `select` to handle both the incoming `stream.Recv()` data and the `<-ctx.Done()` signal.
3.  Demonstrate the timeout by increasing the simulated processing time in `startStreamProcessor` to **200ms**.

<!-- end list -->

```go
// Exercise 2 Skeleton - Fill in the blanks!
// Use the SimulatedASRClientStream and startStreamProcessor from the tutorial above.

func main() {
	// 1. TODO: Create a context with a 100ms timeout
	// ctx, cancel :=
	// defer cancel()

	stream := &SimulatedASRClientStream{
		RequestChan: make(chan *ASRRequest),
		ResponseChan: make(chan *ASRResponse),
	}

	// Modify this function to slow down processing to 200ms to trigger the timeout
	startStreamProcessor(ctx, stream)

	// Goroutine for receiving results
	go func() {
		for i := 1; i <= 3; i++ {
			// 2. TODO: Use select to listen for either a response or context cancellation
			select {
			// case resp := <-stream.ResponseChan:
			// 	fmt.Printf("[Main Receiver] ASR Result: %s\n", resp.Text)
			// case <-ctx.Done():
			// 	fmt.Println("\n[Main Receiver] Context Timeout received!")
			// 	return
			}
		}
	}()

	// Goroutine for sending audio
	// ... (Keep the sending loop as is) ...

	time.Sleep(500 * time.Millisecond) // Wait for the main flow to complete/timeout
	fmt.Println("Main finished.")
}
```

---

## 3\. Advanced State Management: FSM with Mutex 🚦

In an orchestrator, you must manage the state of each agent (e.g., one agent per participant). Concurrent state transitions (e.g., from **Listening** to **Speaking**) must be atomic.

### Core Concept: Mutex-Protected State Machine

We use a simple Go struct to represent the FSM and a `sync.Mutex` to protect state transitions. This guarantees only one goroutine (e.g., the ASR result listener or the interrupt detector) can change the state at any time.

| State          | Transition Triggered by              |
| :------------- | :----------------------------------- |
| **Idle**       | Start of a new conversation.         |
| **Listening**  | Participant audio detected.          |
| **Processing** | Agent sends audio to AI service.     |
| **Speaking**   | Agent plays generated audio to room. |

### Tutorial: Atomic State Transitions

```go
package main

import (
	"fmt"
	"sync"
)

type AgentState string

const (
	Idle       AgentState = "Idle"
	Listening  AgentState = "Listening"
	Processing AgentState = "Processing"
	Speaking   AgentState = "Speaking"
)

// AgentFSM manages the state of a single AI participant.
type AgentFSM struct {
	currentState AgentState
	mu           sync.Mutex // Protects currentState
}

// Transition attempts to change the state atomically.
// It returns true on success, false otherwise (e.g., invalid transition).
func (f *AgentFSM) Transition(from, to AgentState) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.currentState != from {
		fmt.Printf("❌ Invalid transition: Cannot move from %s to %s (current state is %s)\n", from, to, f.currentState)
		return false
	}

	fmt.Printf("✅ Transition successful: %s -> %s\n", from, to)
	f.currentState = to
	return true
}

func (f *AgentFSM) GetState() AgentState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.currentState
}

func main() {
	fsm := &AgentFSM{currentState: Idle}

	var wg sync.WaitGroup

	// Goroutine A: The Interrupt Detector (tries to stop processing)
	wg.Add(1)
	go func() {
		defer wg.Done()
		fsm.Transition(Idle, Listening)
		fsm.Transition(Listening, Processing)

		fmt.Println("[Interrupt Detector] Waiting 50ms...")
		time.Sleep(50 * time.Millisecond)

		// This transition is VALID if the state is Processing
		fsm.Transition(Processing, Listening)
	}()

	// Goroutine B: The ASR Listener (tries to finish processing)
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond) // Start slightly later

		// This transition is INVALID if the Interrupt Detector beat it.
		fsm.Transition(Processing, Speaking)
	}()

	wg.Wait()
	fmt.Printf("Final State: %s\n", fsm.GetState())
}
```

---

### 💡 Exercise 3: Concurrent State Update 💡

**Goal:** Modify the code to simulate two concurrent events attempting to transition the FSM, ensuring only the winner succeeds.

1.  Initialize the FSM to the **`Processing`** state immediately in `main`.
2.  Start two goroutines that both try to transition the state **from `Processing`** at roughly the same time:
    - **Goroutine A:** Tries to transition to **`Speaking`** (simulating ASR completion).
    - **Goroutine B:** Tries to transition to **`Listening`** (simulating a user interruption).
3.  Ensure the successful transition is printed, and the failed one is rejected.

<!-- end list -->

```go
// Exercise 3 Skeleton - Fill in the blanks!
// Use the AgentFSM struct and Transition method from the tutorial above.

func main() {
	// 1. TODO: Initialize the FSM to the Processing state
	// fsm :=

	var wg sync.WaitGroup

	// Goroutine A: ASR Completion (wants to start speaking)
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		// 2a. TODO: Try to transition from Processing to Speaking
		// fsm.Transition(...)
	}()

	// Goroutine B: User Interruption (wants to go back to listening)
	wg.Add(1)
	go func() {
		defer wg.Done()
		// 2b. TODO: Try to transition from Processing to Listening
		// fsm.Transition(...)
	}()

	wg.Wait()
	fmt.Printf("Final State: %s\n", fsm.GetState())
}
```
