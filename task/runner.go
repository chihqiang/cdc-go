package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/chihqiang/cdc-go/lib/retry"
	"github.com/chihqiang/cdc-go/queue/consumer"
	"github.com/chihqiang/cdc-go/types"
	"github.com/chihqiang/logx"
)

// Runner Executes the tasks watching the table a change belongs to
//
// It routes a change to every task watching the table it came from, whichever
// way that change is named: the events a consumer reads, the key of one row, or
// a range of time to work through. A task is told the declaration of the table
// that matched, so it knows where the value it was given comes from.
//
// The runs are safe to use at the same time, and the tables are read once when
// the runner is built, so nothing is written after that. The tasks themselves are
// shared between those runs, which is why an ITask has to be safe for concurrent
// use.
//
// A run stops when its context is canceled: it waits for the tasks it started and
// then reports the cancellation, so nothing is left running behind it. The tasks
// are what the cancellation has to reach, which is why an ITask has to return
// when its context is canceled -- one that does not keeps the shutdown waiting.
type Runner struct {
	// consumer is what Run reads the events from. The other two runs are asked
	// for by a caller, so this is only needed by Run.
	consumer consumer.IConsumer
	retryer  *retry.Retry

	// watched routes a table to the tasks watching it.
	watched watchers

	// mu guards consuming, which keeps a second Run from reading the same
	// middleware at the same time: the two would split the events between them and
	// lose the order they came in.
	mu        sync.Mutex
	consuming bool
}

// NewRunner builds a runner that executes the given tasks for the changes it is
// given. Failures are returned without retrying.
//
// The tables of every task are read once, so a task that declares them cannot
// fail the routing later; a declaration that says too little fails here instead.
// The consumer can be nil when only the runs a caller asks for are used.
func NewRunner(c consumer.IConsumer, tasks ...ITask) (*Runner, error) {
	return buildRunner(c, nil, tasks...)
}

// NewRunnerWithRetry builds a runner that retries task failures encountered
// while handling consumed events, using retryConfig.
//
// The tables of every task are read once, so a task that declares them cannot
// fail the routing later; a declaration that says too little fails here instead.
// The consumer can be nil when only the runs a caller asks for are used.
func NewRunnerWithRetry(c consumer.IConsumer, retryConfig retry.Config, tasks ...ITask) (*Runner, error) {
	retryer, err := retry.New(retryConfig)
	if err != nil {
		return nil, err
	}
	return buildRunner(c, retryer, tasks...)
}

func buildRunner(c consumer.IConsumer, retryer *retry.Retry, tasks ...ITask) (*Runner, error) {
	watched, err := indexTasks(tasks)
	if err != nil {
		return nil, err
	}
	return &Runner{consumer: c, retryer: retryer, watched: watched}, nil
}

// Run Consumes the events and executes the tasks they belong to, until the
// context is canceled or Close is called.
//
// When the runner was built with NewRunnerWithRetry, each task failure is retried
// using the supplied configuration. If it still fails, the change is left
// unacknowledged for the middleware to redeliver. Only one Run at a time reads
// from the consumer.
func (r *Runner) Run(ctx context.Context) error {
	r.mu.Lock()
	if r.consuming {
		r.mu.Unlock()
		return errors.New("the runner is already consuming")
	}
	if r.consumer == nil {
		r.mu.Unlock()
		return errors.New("the runner has no consumer to read the events from")
	}
	r.consuming = true
	eventConsumer := r.consumer
	r.mu.Unlock()

	defer func() {
		r.mu.Lock()
		r.consuming = false
		r.mu.Unlock()
	}()

	return eventConsumer.Consume(ctx, r.handle)
}

// RunByPrimaryKey Executes every task watching table for one row of their main
// table, named by mainPkVal.
//
// table says which table the change is about. It is the Database and Name of one
// of the tables the tasks declared, joined as db.table:
//
//	r.RunByPrimaryKey(ctx, "app.user", types.EventRowData{}, types.NewPrimaryKey(42))     // the user 42 changed
//	r.RunByPrimaryKey(ctx, "app.user_log", types.EventRowData{}, types.NewPrimaryKey(42)) // the user_log rows of it changed
//
// Both name the same row of the main table, which is the row the tasks are run
// for: mainPkVal holds the value of Table.PrimaryKey when table is the main
// table, and the value of Table.RefColumn when it is a sub table.
//
// row is the change the run comes from, and reaches the tasks as it is. A run
// asked for by a caller has no change behind it, and passes the zero value.
//
// Several tasks can watch one table. Use RunTaskByPrimaryKey when only one of
// them has to run.
func (r *Runner) RunByPrimaryKey(ctx context.Context, table string, row types.EventRowData, mainPkVal types.PrimaryKey) error {
	if mainPkVal.IsEmpty() {
		return fmt.Errorf("the run of %s needs the value of the main table's primary key", table)
	}
	watchers, err := r.watched.named(table)
	if err != nil {
		return err
	}

	return r.runEach(ctx, watchers, func(w watcher) error {
		return r.runTask(ctx, w, table, row, mainPkVal)
	})
}

// RunTaskByPrimaryKey Executes the task named taskName for one row of its main
// table, named by mainPkVal.
//
// It is RunByPrimaryKey narrowed to one task, for when several tasks watch the
// same main table. The task is named by its name in the configuration, and the
// table is its main table: `cdc-go-task run-by-pk user-sync 42`. Sub tables are
// only selected by events or by RunAllByTimeRange.
func (r *Runner) RunTaskByPrimaryKey(ctx context.Context, taskName string, row types.EventRowData, mainPkVal types.PrimaryKey) error {
	if mainPkVal.IsEmpty() {
		return fmt.Errorf("the run of task %q needs the value of the main table's primary key", taskName)
	}
	w, err := r.watched.taskNamed(taskName)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	table := tableKeyOf(w.table.Database, w.table.Name)
	return r.runTask(ctx, w, table, row, mainPkVal)
}

// RunByTimeRange Executes every task watching table for the rows of that table
// whose time falls in [start, end).
//
// table says which table to work through. It is the Database and Name of one of
// the tables the tasks declared, joined as db.table:
//
//	r.RunByTimeRange(ctx, "app.user", from, to)     // a day of users
//	r.RunByTimeRange(ctx, "app.user_log", from, to) // a day of their rows
//
// Which column holds that time is for the task to decide, so the range is named
// in the terms of the rows of that table.
//
// Several tasks can watch one table. Use RunTaskByTimeRange when only one of
// them has to run.
func (r *Runner) RunByTimeRange(ctx context.Context, table string, start, end time.Time) error {
	if !start.Before(end) {
		return fmt.Errorf("the range %s to %s of %s is empty: it ends before it starts", start, end, table)
	}
	watchers, err := r.watched.named(table)
	if err != nil {
		return err
	}

	return r.runEach(ctx, watchers, func(w watcher) error {
		return r.runTaskRange(ctx, w, table, start, end)
	})
}

// RunTaskByTimeRange Executes the task named taskName for the rows of its main
// table whose time falls in [start, end).
//
// It is RunByTimeRange narrowed to one task, for the tables several tasks
// watch: `cdc-go-task run-by-range user-sync ...`. Sub tables are only selected
// by RunAllByTimeRange.
func (r *Runner) RunTaskByTimeRange(ctx context.Context, taskName string, start, end time.Time) error {
	if !start.Before(end) {
		return fmt.Errorf("the range %s to %s of task %q is empty: it ends before it starts", start, end, taskName)
	}
	w, err := r.watched.taskNamed(taskName)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	table := tableKeyOf(w.table.Database, w.table.Name)
	return r.runTaskRange(ctx, w, table, start, end)
}

// RunAllByTimeRange Executes every task for the rows of every table it watches
// whose time falls in [start, end), except the tasks exclude leaves out.
//
// It is the whole configuration worked through once: what RunByTimeRange does
// for one named table, this does for all of them, main and sub alike, since the
// rows of each table have their own time column. A task watching several tables
// is therefore run once per table.
//
// Each entry of exclude names a task, and leaves out that task entirely: its main
// table and its sub tables alike. A name no task answers to leaves out nothing,
// so the list can be shared between configurations that do not declare the same
// tasks.
func (r *Runner) RunAllByTimeRange(ctx context.Context, start, end time.Time, exclude ...string) error {
	if !start.Before(end) {
		return fmt.Errorf("the range %s to %s is empty: it ends before it starts", start, end)
	}

	return r.runEach(ctx, r.watched.all(exclude...), func(w watcher) error {
		return r.runTaskRange(ctx, w, tableKeyOf(w.table.Database, w.table.Name), start, end)
	})
}

// handle Executes every task watching the table a change belongs to. It is the
// handler the events are consumed with.
func (r *Runner) handle(ctx context.Context, event types.EventData) error {
	key := tableKeyOf(event.Row.Database, event.Row.Table)
	watchers := r.watched.of(key)
	if len(watchers) == 0 {
		// A subscription can cover more tables than the tasks watch, and a change
		// nobody asked for is not a failure.
		return nil
	}

	return r.runEach(ctx, watchers, func(w watcher) error {
		mainPkVal, found := w.mainPkVal(event)
		if !found {
			// Without it there is no row of the main table to work on: the change
			// does not carry the column the declaration expects. Leaving it for a
			// retry would only deliver the same change again, so it is reported
			// and left behind -- a column renamed in the database shows up here
			// rather than failing the consumption.
			logx.Warn("skipping the change of %s: it carries no value for the column %q, the %s of the declaration, and a change without it names no row of the main table",
				key, w.keyColumn(), w.keyRole())
			return nil
		}
		runTask := func() error {
			return r.runTask(ctx, w, key, event.Row, mainPkVal)
		}
		if r.retryer == nil {
			return runTask()
		}
		return r.retryer.Do(ctx, runTask, nil)
	})
}

// runEach Runs fn for every watcher, each in its own goroutine, and collects what
// they report in the order the watchers are in.
//
// The tasks of one change are independent of each other, so waiting for one to
// finish before starting the next only adds their durations together; the
// watchers are few, so one goroutine each is enough. The errors are put back in
// the order of the watchers, so a failing run is reported the same way every
// time even though the tasks finished in another order.
//
// Every goroutine started here is waited for, so a run that returns leaves
// nothing of itself behind. Stopping one is the work of the context: the tasks
// are given it, and a task that returns when it is canceled is what lets the
// shutdown finish -- there is no way to take a goroutine back.
func (r *Runner) runEach(ctx context.Context, watchers []watcher, fn func(watcher) error) error {
	// Nothing is started for a run that was already given up on: a shutdown that
	// got this far should not see work begin.
	if err := ctx.Err(); err != nil {
		return err
	}

	errs := make([]error, len(watchers))

	var wg sync.WaitGroup
	wg.Add(len(watchers))
	for i, w := range watchers {
		go func() {
			defer wg.Done()
			errs[i] = fn(w)
		}()
	}
	wg.Wait()

	return errors.Join(errs...)
}

// runTask Runs one task for one row of its main table, and wraps what it reports
// with what the run was about.
func (r *Runner) runTask(ctx context.Context, w watcher, tableKey string, row types.EventRowData, mainPkVal types.PrimaryKey) error {
	if err := w.task.RunByPrimaryKey(ctx, w.table, row, mainPkVal); err != nil {
		return fmt.Errorf("the task %q (%T) failed for the row %v of %s: %w",
			w.taskName, w.task, mainPkVal, tableKey, err)
	}
	return nil
}

// runTaskRange Runs one task for a time range of one of its tables, and wraps
// what it reports with what the run was about.
func (r *Runner) runTaskRange(ctx context.Context, w watcher, tableKey string, start, end time.Time) error {
	if err := w.task.RunByTimeRange(ctx, w.table, start, end); err != nil {
		return fmt.Errorf("the task %q (%T) failed for %s to %s of %s: %w",
			w.taskName, w.task, start, end, tableKey, err)
	}
	return nil
}

// Close Stops the consumption and releases the consumer.
func (r *Runner) Close() error {
	if r.consumer == nil {
		return nil
	}
	return r.consumer.Close()
}
