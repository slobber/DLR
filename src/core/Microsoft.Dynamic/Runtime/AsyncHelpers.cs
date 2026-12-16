// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the Apache 2.0 License.
// See the LICENSE file in the project root for more information.

#nullable enable

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;

namespace Microsoft.Scripting.Runtime {
    public sealed class AsyncSuspensionCoordinator {
        private static readonly ConditionalWeakTable<Task, object> YieldTasks = new();
        private static readonly object YieldMarker = new();
        private readonly object _sync = new();
        private Task? _awaiting;
        private ResumeAwaiter? _resume;
        private TaskCompletionSource<object?>? _yieldGate;
        private object? _producedYield;
        private bool _hasProducedYield;
        private long _progressVersion;
        private List<TaskCompletionSource<object?>>? _progressWaiters;
        private bool _enabled = true;
        private int _resumeOnDriverThread;
        private int _sawAwait;
        private int _sawBareYield;
        private Func<IDisposable?>? _executionContext;

        public bool IsEnabled => Volatile.Read(ref _enabled);
        public bool SawAwait => Volatile.Read(ref _sawAwait) != 0;
        public bool SawBareYield => Volatile.Read(ref _sawBareYield) != 0;
        public bool IsExternallyDriven
            => Volatile.Read(ref _executionContext) is not null;
        public bool ShouldWaitForResume
            => IsExternallyDriven || Volatile.Read(ref _resumeOnDriverThread) != 0;
        public long ProgressVersion => Interlocked.Read(ref _progressVersion);

        public void Disable() => Volatile.Write(ref _enabled, false);
        public void ResumeOnDriverThread()
            => Volatile.Write(ref _resumeOnDriverThread, 1);

        public void SetExecutionContext(Func<IDisposable?>? executionContext)
            => Volatile.Write(ref _executionContext, executionContext);

        internal IDisposable? EnterExecutionContext()
            => Volatile.Read(ref _executionContext)?.Invoke();

        public bool ObserveAwait(Task task) {
            Volatile.Write(ref _sawAwait, 1);
            if (IsYield(task)) Volatile.Write(ref _sawBareYield, 1);
            bool incomplete = !task.IsCompleted;
            // A coordinator may be disabled because the coroutine is driven by an
            // external asyncio Task. Its current await is still needed so throw()
            // can follow nested Python coroutine awaits before falling back to the
            // outer state machine.
            lock (_sync) {
                _awaiting = incomplete ? task : null;
                if (incomplete && IsEnabled && ShouldWaitForResume) {
                    _resume ??= new ResumeAwaiter();
                }
                SignalProgress();
            }
            return incomplete;
        }

        public void FinishAwait(Task task) {
            lock (_sync) {
                if (ReferenceEquals(_awaiting, task)) {
                    _awaiting = null;
                }
            }
        }

        public static void MarkYield(Task task) => YieldTasks.AddOrUpdate(task, YieldMarker);

        public static bool IsYield(Task task) => YieldTasks.TryGetValue(task, out _);

        internal ResumeAwaiter WaitForResume(Task awaited) {
            lock (_sync) {
                if (_resume is { IsCompleted: true } completed) {
                    _resume = null;
                    return completed;
                }
                _awaiting = awaited;
                _resume ??= new ResumeAwaiter();
                Monitor.PulseAll(_sync);
                return _resume;
            }
        }

        public bool TryGetAwait([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out Task? awaited) {
            lock (_sync) {
                awaited = _awaiting;
                return awaited is not null;
            }
        }

        public bool Resume() {
            ResumeAwaiter? resume;
            TaskCompletionSource<object?>? yieldGate;
            lock (_sync) {
                resume = _resume;
                yieldGate = _yieldGate;
                if (resume is null || resume.HasContinuation) {
                    _resume = null;
                }
                _awaiting = null;
                _yieldGate = null;
            }
            resume?.Complete();
            yieldGate?.TrySetResult(null);
            return resume is not null;
        }

        public void ResumeAndWait(Task task) {
            ResumeAndWait(task, null);
        }

        public void ResumeAndWait(Task task, object? value) {
            ResumeAwaiter? resume;
            TaskCompletionSource<object?>? yieldGate;
            Task? previousAwait;
            lock (_sync) {
                resume = _resume;
                yieldGate = _yieldGate;
                previousAwait = _awaiting;
                if (resume is null || resume.HasContinuation) {
                    _resume = null;
                }
                _awaiting = null;
                _yieldGate = null;
            }
            resume?.Complete();
            yieldGate?.TrySetResult(value);
            lock (_sync) {
                if (_awaiting is { IsCompleted: true }
                    && !ReferenceEquals(_awaiting, task)) {
                    _awaiting = null;
                }
                // Resuming an await does not necessarily produce a new
                // suspension: the continuation may still be waiting for the
                // same nested Task. Keep that Task observable so send() can
                // return to the event loop instead of blocking it while the
                // Task's continuation waits for loop-thread callbacks.
                if (_awaiting is null
                    && !task.IsCompleted
                    && previousAwait is { IsCompleted: false }) {
                    _awaiting = previousAwait;
                }
                while (_awaiting is null && !task.IsCompleted) {
                    Monitor.Wait(_sync, 100);
                }
            }
        }

        public Task WaitForBareYield() {
            return WaitForYield(null);
        }

        public Task<object?> WaitForYield(object? value) {
            var gate = new TaskCompletionSource<object?>();
            lock (_sync) {
                _yieldGate = gate;
                _awaiting = gate.Task;
                _producedYield = value;
                _hasProducedYield = true;
                SignalProgress();
                Monitor.PulseAll(_sync);
            }
            return gate.Task;
        }

        public Task WaitForProgress(long version) {
            lock (_sync) {
                if (_progressVersion != version) {
                    return Task.CompletedTask;
                }

                var waiter = new TaskCompletionSource<object?>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                (_progressWaiters ??= new List<TaskCompletionSource<object?>>()).Add(waiter);
                return waiter.Task;
            }
        }

        public bool TryConsumeYield(out object? value) {
            lock (_sync) {
                if (!_hasProducedYield) {
                    value = null;
                    return false;
                }
                value = _producedYield;
                _producedYield = null;
                _hasProducedYield = false;
                return true;
            }
        }

        public void NotifyCompleted() {
            lock (_sync) {
                SignalProgress();
                Monitor.PulseAll(_sync);
            }
        }

        private void SignalProgress() {
            _progressVersion++;
            if (_progressWaiters is null) {
                return;
            }

            foreach (TaskCompletionSource<object?> waiter in _progressWaiters) {
                waiter.TrySetResult(null);
            }
            _progressWaiters.Clear();
        }

        internal sealed class ResumeAwaiter : INotifyCompletion {
            private Action? _continuation;
            private bool _completed;

            public bool IsCompleted {
                get {
                    lock (this) {
                        return _completed;
                    }
                }
            }

            public bool HasContinuation {
                get {
                    lock (this) {
                        return _continuation is not null;
                    }
                }
            }

            public ResumeAwaiter GetAwaiter() => this;

            public void OnCompleted(Action continuation) {
                bool run;
                lock (this) {
                    run = _completed;
                    if (!run) _continuation = continuation;
                }
                if (run) continuation();
            }

            public void GetResult() { }

            public void Complete() {
                Action? continuation;
                lock (this) {
                    if (_completed) return;
                    _completed = true;
                    continuation = _continuation;
                    _continuation = null;
                }
                continuation?.Invoke();
            }
        }
    }

    /// <summary>
    ///   Runtime-async orchestrator for <see cref="Microsoft.Scripting.Ast.AsyncExpression"/>.
    /// </summary>
    public static class AsyncHelpers {
        private static readonly AsyncLocal<AsyncSuspensionCoordinator?> s_currentCoordinator = new();

        /// <summary>
        /// The coordinator of the async body currently executing on this logical
        /// flow. Used to gate generator-based coroutine bare yields until the
        /// asyncio Task explicitly resumes the outer coroutine.
        /// </summary>
        public static AsyncSuspensionCoordinator? CurrentCoordinator
            => s_currentCoordinator.Value;

        /// <summary>
        ///  Drives a language function body, awaiting each yielded <see cref="Task"/> and feeding the result back through <paramref
        ///  name="valueSlot"/>. Faulted awaits are routed through <paramref name="exceptionSlot"/> so the body's try/except can observe
        ///  them at the resumption point — this is how <c>async for</c>'s <c>StopAsyncIteration</c> catch works.
        /// </summary>
        /// <param name="states">The body's state machine — an enumerator of yielded awaitables.</param>
        /// <param name="valueSlot">
        ///   While the body is running, this is where the driver writes each awaited result before resuming the body (read by the body at
        ///   the resume point of each <c>await</c>). After the body completes, this is where the body has stored its final return value,
        ///   which becomes the returned Task's result. The two uses do not overlap: the body has consumed (or discarded) any per-await
        ///   value before its final assignment runs.
        /// </param>
        /// <param name="exceptionSlot">
        ///   Faulted/cancelled await is parked here so the body's rewriter can rethrow it at the resume point via <see
        ///   cref="ExceptionDispatchInfo"/>.
        /// </param>
        /// <param name="interrupts">
        ///   Optional source of exceptions to raise inside the body at its awaits, any number of times; see remarks and <see
        ///   cref="AsyncInterruptSource"/>.
        /// </param>
        /// <param name="observer">
        ///   Optional observer, notified as the body starts, suspends, resumes and returns, and of its outcome; see <see
        ///   cref="AsyncBodyEvent"/>.
        /// </param>
        /// <param name="cancellationToken">
        ///   Caller's cancellation token. Sampled at each loop iteration and linked to each
        ///   awaited task; see remarks for the cancellation model.
        /// </param>
        /// <remarks>
        ///   This method is itself an <c>async Task</c> whose IL is produced by Roslyn (on .NET 11+, under feature
        ///   <c>runtime-async=on</c>), so each <c>await</c> below becomes a real .NET 11+ runtime-async
        ///   opcode. The state machine of the language function body is delegated to a <c>GeneratorRewriter</c>-produced <see
        ///   cref="IEnumerator{T}"/> of yielded tasks. On older runtimes, the same method is compiled by Roslyn without runtime-async
        ///   support, so it compiles to a Roslyn-generated async state machine.
        ///
        ///   <para>Continuation scheduling is determined by the caller's <see cref="SynchronizationContext"/> / <see cref="TaskScheduler"/>
        ///   — the awaits here do not call <c>ConfigureAwait(false)</c>, so a host that installs a single-threaded context (e.g. an
        ///   asyncio-style event loop) pins every resumption to its loop thread.</para>
        ///
        ///   <para>Cancellation is cooperative and follows asyncio's model: <paramref name="cancellationToken"/> is sampled at each loop
        ///   iteration (so a stretch of synchronously-resolved awaits is still cancellable) and is linked to each suspended task so a
        ///   cancellation request unblocks an in-flight await even when the awaited task does not honor the token itself. In either case
        ///   the resulting <see cref="OperationCanceledException"/> is routed through <paramref name="exceptionSlot"/> so it surfaces at
        ///   the body's next resume point — exactly the place a body-level <c>try/except</c> around the <c>await</c> expects to observe it.
        ///   If the body lets the exception propagate, it bubbles out of <see cref="DriveAsync"/> and the returned Task transitions to <see
        ///   cref="TaskStatus.Canceled"/> because the OCE's token matches.</para>
        ///
        ///   <para>An exception from <paramref name="interrupts"/> is routed the same way, at the await the body is suspended at, or at
        ///   its next await if it is running. Unlike cancellation, it is delivered once, so the body can handle it and continue. If it is
        ///   pending before the body starts, the body doesn't run and the returned Task fails with it; if the body returns while it is
        ///   pending, the Task fails with it instead of returning the result. If it wins over an exception the await would have raised,
        ///   that exception is passed to <paramref name="observer"/> with <see cref="AsyncBodyEventKind.Resumed"/>.</para>
        ///
        ///   <para>This method is not obsolete but is not part of the public API surface; do not call it directly from source-level code.
        ///   It is made public only for internal use by the DLR.</para>
        /// </remarks>
        [Obsolete("do not call this method directly from source-level code", error: true)]
        [EditorBrowsable(EditorBrowsableState.Never)]
        public static async Task<object?> DriveAsync(IEnumerator<object?> states,
                                                     StrongBox<object?> valueSlot,
                                                     StrongBox<Exception?> exceptionSlot,
                                                     AsyncInterruptSource? interrupts,
                                                     IObserver<AsyncBodyEvent>? observer,
                                                     CancellationToken cancellationToken,
                                                     AsyncSuspensionCoordinator? coordinator = null) {

            if (interrupts?.Start(cancellationToken) is Exception early) {
                observer?.OnError(early);
                ExceptionDispatchInfo.Capture(early).Throw();
            }

            AsyncSuspensionCoordinator? previousCoordinator = s_currentCoordinator.Value;
            if (coordinator is not null
                && (previousCoordinator is null || coordinator.IsEnabled)) {
                s_currentCoordinator.Value = coordinator;
            }
            try {
                observer?.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Started, null));
                while (true) {
                    bool moved;
                    using (coordinator?.EnterExecutionContext()) {
                        try {
                            moved = states.MoveNext();
                        } catch (Exception ex) when (observer is not null) {
                            // The body has raised: the task fails with the exception.
                            interrupts?.Close();
                            observer.OnError(ex);
                            throw;
                        }
                    }
                    if (!moved) break;
                    object? item = states.Current;
                    // The body has consumed the previous await's value or
                    // exception before yielding its next awaitable.
                    valueSlot.Value = null;
                    exceptionSlot.Value = null;

                    // Surface an interrupt or cancellation at the just-yielded suspension point so the body's try/except around
                    // `await` can observe it.
                    // Checked here as well as in the WaitAsync branch so that a stretch of synchronously-resolved yields
                    // can still be interrupted. An interrupt is delivered once; cancellation stays.
                    if (interrupts?.TakePending() is Exception interrupt) {
                        valueSlot.Value = null;
                        exceptionSlot.Value = interrupt;
                        continue;
                    }
                    if (cancellationToken.IsCancellationRequested) {
                        valueSlot.Value = null;
                        exceptionSlot.Value = new OperationCanceledException(cancellationToken);
                        continue;
                    }

                    if (item is Task task) {
                        try {
                            bool observesAwait = coordinator?.ObserveAwait(task) == true;
                            if (observesAwait &&
                                coordinator!.IsEnabled &&
                                coordinator.ShouldWaitForResume) {
                                await coordinator.WaitForResume(task);
                            }
                            // The interrupt source's token is cancelled by an interrupt as well as by cancellationToken.
                            bool interruptible = interrupts is not null;
                            CancellationToken token = interruptible && !task.IsCompleted
                                ? interrupts!.GetToken()
                                : cancellationToken;
                            // Task.WaitAsync is BCL on net6+, polyfilled by Meziantou.Polyfill on net4x/netstandard2.0.
                            Task waiting = task.WaitAsync(token);

                            // Only an await of a task that hasn't completed gives up the thread. If the task completes before the await,
                            // the await continues on this thread, so the observer still gets a matching pair.
                            bool suspends = observer is not null && !waiting.IsCompleted;
                            if (suspends) observer!.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Awaiting, task));
                            try {
                                // No ConfigureAwait(false): honour caller's SyncContext / TaskScheduler.
                                await waiting;
                                valueSlot.Value = ExtractTaskResult(task);
                                exceptionSlot.Value = null;
                            } catch (Exception ex) {
                                // The body's rewriter inserts a check after each yield that rethrows this on the resumed thread,
                                // so a try/except inside `await` can catch it (including the cancellation OCE from WaitAsync).
                                valueSlot.Value = null;
                                exceptionSlot.Value = ex;
                            }
                            Exception? superseded = interruptible
                                ? ResolveInterruptibleAwait(valueSlot, exceptionSlot, interrupts!, coordinator, token, cancellationToken)
                                : null;
                            if (suspends) observer!.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Resumed, superseded));
                        } finally {
                            coordinator?.FinishAwait(task);
                        }
                    } else {
                        // Synchronously-produced value forwards straight through.
                        valueSlot.Value = item;
                        exceptionSlot.Value = null;
                    }
                }

                // Body has completed: its final assignment has just written into valueSlot
                // (see AsyncExpression.BuildReduction), so the per-await role of the slot
                // is over and the same slot now carries the function's return value.
                observer?.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Returning, valueSlot.Value));

                // An interrupt the body hasn't observed fails the task instead.
                if (interrupts?.Close() is Exception late) {
                    observer?.OnError(late);
                    ExceptionDispatchInfo.Capture(late).Throw();
                }
                observer?.OnCompleted();
            } finally {
                s_currentCoordinator.Value = previousCoordinator;
                interrupts?.Close();
            }

            return valueSlot.Value;
        }


        /// <summary>
        ///   Settles what the body observes after an await that waited on the token of <paramref name="interrupts"/>.
        ///   Returns the exception the await would have raised if an interrupt wins over it, otherwise <see langword="null"/>.
        /// </summary>
        private static Exception? ResolveInterruptibleAwait(
            StrongBox<object?> valueSlot,
            StrongBox<Exception?> exceptionSlot,
            AsyncInterruptSource interrupts,
            AsyncSuspensionCoordinator? coordinator,
            CancellationToken token,
            CancellationToken cancellationToken) {
            // Whether the token, and not the awaited task, ended the wait.
            // Task.WaitAsync (and its polyfill since Meziantou.Polyfill 1.0.172) cancels with the token it was given,
            // which only the interrupt source hands out.
            // A completed await and its Python cancellation may both carry
            // the default token. Equality alone would discard the original exception.
            bool waitCancelled = token.IsCancellationRequested
                && exceptionSlot.Value is OperationCanceledException oce
                && oce.CancellationToken == token;

            if (interrupts.TakePending() is Exception interrupt) {
                if (coordinator is not null && exceptionSlot.Value is not null and not OperationCanceledException) {
                    // Coordinated coroutines deliver the completed fault before a
                    // queued cancellation. Ordinary DLR awaits report it as superseded.
                    return null;
                }
                // A pending interrupt wins over the awaited result or exception.
                Exception? superseded = waitCancelled ? null : exceptionSlot.Value;
                valueSlot.Value = null;
                exceptionSlot.Value = interrupt;
                return superseded;
            }
            if (waitCancelled) {
                // With no interrupt pending, only cancellationToken cancels the interrupt source's token: report the caller's token.
                exceptionSlot.Value = new OperationCanceledException(cancellationToken);
            }
            return null;
        }


#if NET
        /// <summary>
        ///   Drives a language async-generator body, producing an <see cref="IAsyncEnumerable{T}"/> of object.
        ///   The async-enumerable version of <see cref="DriveAsync"/>.
        /// </summary>
        /// <remarks>
        ///   The body's state machine (an <see cref="IEnumerator{T}"/> from <c>GeneratorRewriter</c>) yields two
        ///   kinds of items, discriminated by type:
        ///   <list type="bullet">
        ///     <item><see cref="AwaitPoint"/> — an internal suspension point. The driver awaits its Task and feeds
        ///     the result back through <paramref name="valueSlot"/> (faults/cancellation through
        ///     <paramref name="exceptionSlot"/>), exactly like <see cref="DriveAsync"/>. Not emitted to the consumer.</item>
        ///
        ///     <item>anything else — a value produced by a language-level <c>yield</c>; emitted to the consumer via
        ///     <c>yield return</c>. A yielded Task is NOT an <see cref="AwaitPoint"/>, so it is surfaced as a value,
        ///     never awaited — this is the disambiguation that lets <c>await</c> and <c>yield</c> coexist.</item>
        ///   </list>
        ///
        ///   <para>Interrupts from <paramref name="interrupts"/> and cancellation are raised at awaits only, as in <see cref="DriveAsync"/>:
        ///   the body doesn't observe the exception slot after a language-level <c>yield</c>. An interrupt that arrives while the consumer
        ///   holds the body at a <c>yield</c> stays pending until the body's next await, or fails the enumeration if the body ends first.
        ///   The body starts at the first <c>MoveNextAsync</c>.</para>
        ///
        ///   <para><paramref name="observer"/> is notified as in <see cref="DriveAsync"/>, and also around each value handed to the
        ///   consumer, since the consumer decides when, and on which thread, the body continues. If the consumer abandons the body at a
        ///   <c>yield</c>, by disposing the enumerator, the observer's last call is <see cref="IObserver{T}.OnCompleted"/>.</para>
        ///
        ///   <para>This method is not obsolete but is not part of the public API surface; do not call it directly from source-level code.
        ///   It is made public only for internal use by the DLR.</para>
        /// </remarks>
        [Obsolete("do not call this method directly from source-level code", error: true)]
        [EditorBrowsable(EditorBrowsableState.Never)]
        public static async IAsyncEnumerable<object?> DriveAsyncEnumerable(IEnumerator<object?> states,
                                                                           StrongBox<object?> valueSlot,
                                                                           StrongBox<Exception?> exceptionSlot,
                                                                           AsyncInterruptSource? interrupts,
                                                                           IObserver<AsyncBodyEvent>? observer,
                                                                           [EnumeratorCancellation] CancellationToken cancellationToken) {

            if (interrupts?.Start(cancellationToken) is Exception early) {
                observer?.OnError(early);
                ExceptionDispatchInfo.Capture(early).Throw();
            }

            // Whether the consumer holds the body at a `yield`, where it can abandon it by disposing the enumerator.
            bool yielded = false;
            try {
                observer?.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Started, null));
                while (true) {
                    try {
                        if (!states.MoveNext()) break;
                    } catch (Exception ex) when (observer is not null) {
                        // The body has raised: the enumeration throws the exception.
                        interrupts?.Close();
                        observer.OnError(ex);
                        throw;
                    }
                    object? item = states.Current;

                    if (item is AwaitPoint awaitPoint) {
                        if (interrupts?.TakePending() is Exception interrupt) {
                            valueSlot.Value = null;
                            exceptionSlot.Value = interrupt;
                            continue;
                        }
                        if (cancellationToken.IsCancellationRequested) {
                            valueSlot.Value = null;
                            exceptionSlot.Value = new OperationCanceledException(cancellationToken);
                            continue;
                        }

                        // Suspension point — await internally, do not surface to the consumer.
                        Task task = awaitPoint.Task;
                        bool interruptible = interrupts is not null;
                        CancellationToken token = interruptible && !task.IsCompleted
                            ? interrupts!.GetToken()
                            : cancellationToken;
                        Task waiting = task.WaitAsync(token);
                        bool suspends = observer is not null && !waiting.IsCompleted;
                        if (suspends) observer!.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Awaiting, task));
                        try {
                            await waiting;
                            valueSlot.Value = ExtractTaskResult(task);
                            exceptionSlot.Value = null;
                        } catch (Exception ex) {
                            valueSlot.Value = null;
                            exceptionSlot.Value = ex;
                        }
                        Exception? superseded = interruptible
                            ? ResolveInterruptibleAwait(valueSlot, exceptionSlot, interrupts!, null, token, cancellationToken)
                            : null;
                        if (suspends) observer!.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Resumed, superseded));
                    } else {
                        // Value from a language-level `yield` — emit it.
                        observer?.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Yielding, item));
                        yielded = true;
                        yield return item;
                        yielded = false;
                        observer?.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Resumed, null));

                        // No value flows back in for a plain `async for`;
                        // Clear the slots so the body's resume of the yield expression observes null.
                        valueSlot.Value = null;
                        exceptionSlot.Value = null;
                    }
                }

                // The body has ended. An interrupt it hasn't observed fails the enumeration.
                observer?.OnNext(new AsyncBodyEvent(AsyncBodyEventKind.Returning, null));
                if (interrupts?.Close() is Exception late) {
                    observer?.OnError(late);
                    ExceptionDispatchInfo.Capture(late).Throw();
                }
                observer?.OnCompleted();
            } finally {
                // Also reached when the consumer disposes the enumerator early.
                interrupts?.Close();
                if (yielded) observer?.OnCompleted();
            }
        }
#endif


        private static object? ExtractTaskResult(Task task) {
            // Fast-track for the most common case (e.g. IronPython): all awaitables are normalized to Task<object?>.
            if (task is Task<object?> to) return to.Result;

            Type t = task.GetType();

            // Non-generic Task subclass: no Result property exists. Covers Task.CompletedTask, Task.Delay's DelayPromise,
            // Task.WhenAll's non-generic overload, etc. IsGenericType is a flag check on Type — far cheaper than GetProperty.
            if (!t.IsGenericType) return null;

            // The runtime type may be a Task<TResult> subclass (e.g. AsyncStateMachineBox<TStateMachine,TResult>, or RuntimeAsyncTask<T>);
            // so find Task<TResult>.Result through inheritance hierarchy.
            // This may be incorrect in the unlikely (and bad) case if the subclass shadows Result (e.g. new T2 Result {...} - not in BCL/CLR)
            var prop = t.GetProperty("Result");

            // Non-generic Task subclass that still wasn't caught above (defensive — shouldn't happen given IsGenericType).
            if (prop is null) return null;

            // Roslyn-emitted or CLR async Task uses an internal VoidTaskResult type argument; surface that as null.
            if (!prop.PropertyType.IsVisible) return null;

            // Task<TResult>.Result, may be null, which is OK (and is null if task has not completed yet; not happening here)
            return prop.GetValue(task);
        }
    }


    /// <summary>
    ///   Marker wrapping a <see cref="Task"/> to flag an await-suspension point inside an async-generator body,
    ///   distinguishing it from a value produced by a language-level <c>yield</c>. Emitted by
    ///   <see cref="Microsoft.Scripting.Ast.AsyncEnumerableExpression"/>'s await rewrite and consumed by
    ///   <see cref="AsyncHelpers.DriveAsyncEnumerable"/>.
    /// </summary>
    internal sealed class AwaitPoint(Task task) {
        public Task Task { get; } = task;
    }
}
