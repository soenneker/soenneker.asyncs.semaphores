using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

namespace Soenneker.Asyncs.Semaphores;

internal sealed class Waiter : WaiterNode, IValueTaskSource<SemaphoreLease>
{
    private const int _completedBit = 4;
    private const int _consumedBit = 1;
    private const int _dequeuedBit = 2;

    // Keep common bursts reusable without permanently rooting peak queue depth per thread.
    private const int _maxPooledWaiters = 128;

    [ThreadStatic]
    private static (Waiter? Head, int Count) _pool;

    private int _state;
    private ManualResetValueTaskSourceCore<SemaphoreLease> _core = new() {RunContinuationsAsynchronously = true};
    private CancellationTokenRegistration _registration;
    private bool _cancellable;

    private Waiter()
    {
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static Waiter Rent()
    {
        Waiter? waiter = _pool.Head;

        if (waiter is not null)
        {
            _pool.Count--;
            _pool.Head = (Waiter?)waiter.Next;
            waiter.Next = null;
            return waiter;
        }

        return new Waiter();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ValueTask<SemaphoreLease> NewValueTask()
        => new(this, _core.Version);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ValueTask<SemaphoreLease> NewValueTask(CancellationToken cancellationToken)
    {
        if (cancellationToken.CanBeCanceled)
            RegisterCancellation(cancellationToken);

        return new ValueTask<SemaphoreLease>(this, _core.Version);
    }

    private void RegisterCancellation(CancellationToken cancellationToken)
    {
        _cancellable = true;
        _registration = cancellationToken.UnsafeRegister(static (state, token) =>
        {
            var waiter = (Waiter)state!;
            if (waiter.TryComplete())
                waiter._core.SetException(new OperationCanceledException(token));
        }, this);
    }

    // Registration disposal joins the callback before reuse. A canceled rental
    // also waits for both dequeue and consumption before resetting this word.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryComplete() => Interlocked.CompareExchange(ref _state, _completedBit, 0) == 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryGrant(AsyncSemaphore semaphore)
    {
        if (_cancellable && !TryComplete())
            return false;

        _core.SetResult(new SemaphoreLease(semaphore));
        return true;
    }

    public SemaphoreLease GetResult(short token)
    {
        if (_cancellable)
            return GetCancellableResult(token);

        SemaphoreLease result = _core.GetResult(token);
        _core.Reset();
        Recycle(this);
        return result;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private SemaphoreLease GetCancellableResult(short token)
    {
        // Failed waiters can still be queued. Only a grant allows immediate reuse.
        bool granted = false;

        try
        {
            SemaphoreLease result = _core.GetResult(token);
            granted = true;
            return result;
        }
        finally
        {
            ResetCancellation();
            _core.Reset();

            if (granted)
            {
                _cancellable = false;
                Recycle(this);
            }
            else
                MarkConsumed();
        }
    }

    private void ResetCancellation()
    {
        _registration.Dispose();
        _registration = default;
    }

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        => _core.OnCompleted(continuation, state, token, flags);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void MarkConsumed()
    {
        if ((Interlocked.Or(ref _state, _consumedBit) & _dequeuedBit) != 0)
        {
            _cancellable = false;
            Recycle(this);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void MarkDequeued()
    {
        if ((Interlocked.Or(ref _state, _dequeuedBit) & _consumedBit) != 0)
        {
            _cancellable = false;
            Recycle(this);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Recycle(Waiter waiter)
    {
        waiter._state = 0;
        if (_pool.Count >= _maxPooledWaiters)
            return;

        _pool.Count++;
        waiter.Next = _pool.Head;
        _pool.Head = waiter;
    }
}
