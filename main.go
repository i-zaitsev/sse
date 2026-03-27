package main

import (
    "io"
    "bufio"
    "context"
    "fmt"
    "log/slog"
    "embed"
    "os"
    "time"
    "math/rand"
    "os/signal"
    "syscall"
    "errors"
    "sync"
    "net/http"
    "html/template"
)

func main() {
    os.Exit(run())
}

func run() int {
    s := newServer("127.0.0.1:8080")

    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    if err := s.listenAndServe(ctx); err != nil {
        return 1
    }

    return 0
}

//go:embed templates/*.html
var templateFS embed.FS
var templates = template.Must(template.ParseFS(templateFS, "templates/*.html"))

type registry struct {
    mu sync.Mutex
    uniq int
    tasks map[string]*task
}

func newRegistry() *registry {
    return &registry{tasks: make(map[string]*task)}
}

var reg = newRegistry()

func (r *registry) next() int {
    r.mu.Lock()
    defer r.mu.Unlock()
    r.uniq++
    return r.uniq
}

func (r *registry) list() []*task {
    r.mu.Lock()
    defer r.mu.Unlock()
    tasks := make([]*task, 0, len(reg.tasks))
    for _, t := range reg.tasks {
        tasks = append(tasks, t)
    }
    return tasks
}

func (r *registry) add(t *task) {
    r.mu.Lock()
    defer r.mu.Unlock()
    r.tasks[t.id] = t
}

func (r *registry) get(id string) (*task, bool) {
    r.mu.Lock()
    defer r.mu.Unlock()
    task, ok := r.tasks[id]
    return task, ok
}

type task struct {
    id string
    dur time.Duration
    logs []string
    stopped bool
    notify chan struct{}
    mu sync.Mutex
}

func newTask(id string) *task {
    t := &task{
        id: id,
        notify: make(chan struct{}, 1),
    }
    go t.run()
    return t
}

func (t *task) run() {
    n := 3 + rand.Intn(5)
    for i := 0; i < n; i++ {
        line := fmt.Sprintf("step %d: doing work", i)
        t.mu.Lock()
        t.logs = append(t.logs, line)
        t.mu.Unlock()
        select {
        case t.notify <- struct{}{}:
        default:
        }
        time.Sleep(time.Duration(100 + rand.Intn(400)) * time.Millisecond)
    }
    t.mu.Lock()
    t.stopped = true
    t.mu.Unlock()
    select {
    case t.notify <- struct{}{}:
    default:
    }
}

func (t *task) reader(ctx context.Context) io.Reader {
    pr, pw := io.Pipe()
    go func() {
        defer pw.Close()
        pos := 0
        for {
            t.mu.Lock()
            lines := t.logs[pos:]
            stopped := t.stopped
            t.mu.Unlock()
            for _, line := range lines {
                fmt.Fprintln(pw, line)
                pos++
            }
            if stopped {
                return
            }
            select {
            case <-t.notify:
            case <-ctx.Done():
                return
            }
        }
    }()
    return pr
}

func (t *task) status() string {
    if t.stopped {
        return "stopped"
    } else {
        return "running"
    }
}

type server struct {
    addr string
    handler http.Handler
}

func newServer(addr string) *server {
    mux := http.NewServeMux()
    mux.HandleFunc("GET /{$}", index) 
    mux.HandleFunc("GET /ping", ping)
    mux.HandleFunc("GET /logs", handleLogs)
    mux.HandleFunc("POST /tasks/new", spawnNewTask) 
    mux.HandleFunc("GET /tasks/{id}", inspectTask)
    return &server{addr: addr, handler: mux}
}

func (s *server) listenAndServe(ctx context.Context) error {
    srv := &http.Server{Addr: s.addr, Handler: s.handler}

    go func() {
        <-ctx.Done()
        slog.Info("web: shutting down")
        if err := srv.Shutdown(context.Background()); err != nil {
            slog.Error("web: shutdown", "err", err)
        }
    }()

    slog.Info("web: listening", "addr", s.addr)

    if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
        return err
    }

    return nil
}

func index(w http.ResponseWriter, r *http.Request) {
    tasks := reg.list()
    tasksData := make([]struct{ID, Status string}, len(tasks))
    for i, task := range tasks {
        tasksData[i].ID = task.id
        tasksData[i].Status = task.status()
    }
    if err := templates.ExecuteTemplate(w, "index.html", tasksData); err != nil {
        slog.Warn("failed to render template", "err", err)
    }
}

func ping(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "text/event-stream")
    w.WriteHeader(http.StatusOK)
    count := 0
    for {
        select {
        case <-r.Context().Done():
            return
        default:
            // keep going
        }
        count++
        fmt.Fprintf(w, "event: ping\n")
        fmt.Fprintf(w, fmt.Sprintf("data: step %d\n\n", count))
        if f, ok := w.(http.Flusher); ok {
            f.Flush()
        }
        time.Sleep(1 * time.Second)
    }
}

func handleLogs(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "text/event-stream")
    w.WriteHeader(http.StatusOK)
    
    pr, pw := io.Pipe()

    go func() {
        for i := 0; i < 5; i++ {
            fmt.Fprintf(pw, "line: %d\n", i)
            dt := time.Duration(100 + rand.Intn(500))
            time.Sleep(dt * time.Millisecond)
        }
        pw.Close()
    }()

    const (
        kb = 1024
        mb = 1024 * kb
    )
    buf := make([]byte, 64 * kb)
    logs := bufio.NewScanner(pr)
    logs.Buffer(buf, mb)

    for logs.Scan() {
        line := logs.Text()
        fmt.Fprintf(w, "event: log\n")
        fmt.Fprintf(w, fmt.Sprintf("data: <li>%s</li>\n\n", line))
        if f, ok := w.(http.Flusher); ok {
            f.Flush()
        }
    }

    fmt.Fprintf(w, "event: done\ndata: \n\n")
}

func spawnNewTask(w http.ResponseWriter, r *http.Request) {
    slog.Info("new task requested")
    w.Header().Set("Content-Type", "text/html")
    w.WriteHeader(http.StatusOK)
    t := newTask(fmt.Sprintf("task-%d", reg.next()))
    reg.add(t)
    if err := templates.ExecuteTemplate(w, "task.html", struct{
        ID, Status string
    }{
        t.id, 
        t.status(),
    }); err != nil {
        slog.Error("failed to render template", "err", err)
    }
}

func inspectTask(w http.ResponseWriter, r *http.Request) {
    id := r.PathValue("id")
    
    t, ok := reg.get(id)
    if !ok {
        http.NotFound(w, r)
        return
    }

    if r.Header.Get("Accept") == "text/event-stream" {
        w.Header().Set("Content-Type", "text/event-stream")
        rr := t.reader(r.Context())
        sc := bufio.NewScanner(rr)
        for sc.Scan() {
            fmt.Fprintf(w, "event: log\ndata: <li>%s</li>\n\n", sc.Text())
            if f, ok := w.(http.Flusher); ok {
                f.Flush()
            }
        }
        fmt.Fprintf(w, "event: done\ndata: %s\n\n", t.status())
        return
    }

    w.Header().Set("Content-Type", "text/html")
    templates.ExecuteTemplate(w, "task-view.html", struct{ID, Status string}{t.id, t.status()})
}
