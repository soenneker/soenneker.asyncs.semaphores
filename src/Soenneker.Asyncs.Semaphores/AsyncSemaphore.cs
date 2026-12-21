using Soenneker.Asyncs.Semaphores.Abstract;
using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.Asyncs.Semaphores;

public sealed class AsyncSemaphore : IAsyncSemaphore
{
    private const long _countMask = uint.MaxValue;
    private const long _handoffUnit = 1L << 32;

    // Low 32 bits: signed permit/waiter count. High 32 bits: handoffs awaiting the single queue consumer.
    private long _state;
    private Waiter? _frontWaiter;
    private WaiterQueue? _waiterQueue;

    /// <summary>
    /// Creates a semaphore whose initial and maximum permit counts are both <paramref name="count"/>.
    /// </summary>
    /// <param name="count">The number of permits available initially and the maximum number of permits.</param>
    public AsyncSemaphore(int count) : this(count, count)
    {
    }

    /// <summary>
    /// Creates a semaphore with the specified initial and maximum permit counts.
    /// </summary>
    /// <param name="initialCount">The number of permits initially available.</param>
    /// <param name="maxCount">The maximum number of permits.</param>
    public AsyncSemaphore(int initialCount, int maxCount)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxCount, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(initialCount);

        if (initialCount > maxCount)
            throw new ArgumentOutOfRangeException(nameof(initialCount), initialCount,
                "The initial count cannot exceed the maximum count.");

        _state = (uint)initialCount;
        MaxCount = maxCount;
    }

    public int CurrentCount
    {
        get
        {
            int count = GetCount(Volatile.Read(ref _state));
            return count > 0 ? count : 0;
        }
    }

    public int MaxCount { get; }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask<SemaphoreLease> Acquire()
    {
        long state = Volatile.Read(ref _state);

        while (GetCount(state) > 0)
        {
            long observed = Interlocked.CompareExchange(ref _state, state - 1, state);

            if (observed == state)
                return new ValueTask<SemaphoreLease>(new SemaphoreLease(this));

            state = observed;
        }

        return AcquireSlow(state);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask<SemaphoreLease> Acquire(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<SemaphoreLease>(cancellationToken);

        long state = Volatile.Read(ref _state);

        while (GetCount(state) > 0)
        {
            long observed = Interlocked.CompareExchange(ref _state, state - 1, state);

            if (observed == state)
                return new ValueTask<SemaphoreLease>(new SemaphoreLease(this));

            state = observed;
        }

        return AcquireSlow(state, cancellationToken);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private ValueTask<SemaphoreLease> AcquireSlow(long state)
    {
        long updated = DecrementCount(state);
        if (GetCount(updated) >= 0)
            return new ValueTask<SemaphoreLease>(new SemaphoreLease(this));

        Waiter waiter = Waiter.Rent();
        ValueTask<SemaphoreLease> result = waiter.NewValueTask();
        Publish(waiter, updated);
        return result;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private ValueTask<SemaphoreLease> AcquireSlow(long state, CancellationToken cancellationToken)
    {
        long updated = DecrementCount(state);
        if (GetCount(updated) >= 0)
            return new ValueTask<SemaphoreLease>(new SemaphoreLease(this));

        Waiter waiter = Waiter.Rent();
        ValueTask<SemaphoreLease> result = waiter.NewValueTask(cancellationToken);
        Publish(waiter, updated);
        return result;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Publish(Waiter waiter, long updated)
    {
        // Only the first unassigned waiter with no pending drain can use the
        // slot. A concurrent direct release may still be detaching its waiter.
        if (updated == uint.MaxValue && Interlocked.CompareExchange(ref _frontWaiter, waiter, null) is null)
            return;

        (Volatile.Read(ref _waiterQueue) ?? CreateWaiterQueue()).Queue.Enqueue(waiter);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryAcquire(out SemaphoreLease lease)
    {
        if (TryTakePermit())
        {
            lease = new SemaphoreLease(this);
            return true;
        }

        lease = default;
        return false;
    }

    public int Release() => ReleaseCore(1);

    public int Release(int releaseCount)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(releaseCount, 1);
        return ReleaseCore(releaseCount);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ReleaseLease()
    {
        long state = Volatile.Read(ref _state);

        if ((ulong)state <= int.MaxValue)
        {
            long observed = Interlocked.CompareExchange(ref _state, state + 1, state);

            if (observed == state)
                return;

            state = observed;
        }

        if (CanHandoffDirectly(state))
        {
            long observed = Interlocked.CompareExchange(ref _state, 0, state);

            if (observed == state)
            {
                ReleaseFinalWaiter();
                return;
            }

            state = observed;
        }

        ReleaseLeaseSlow(state);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ReleaseLeaseSlow(long state)
    {
        while (true)
        {
            int count = GetCount(state);
            int pending = GetPendingHandoffs(state);
            bool direct = CanHandoffDirectly(state);
            long updated = Compose(count + 1, direct || count >= 0 ? pending : pending + 1);
            long observed = Interlocked.CompareExchange(ref _state, updated, state);

            if (observed != state)
            {
                state = observed;
                continue;
            }

            if (count >= 0)
                return;

            if (direct)
                ReleaseFinalWaiter();
            else if (pending == 0)
                DrainWaiters(1);

            return;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int ReleaseCore(int releaseCount)
    {
        long state = Volatile.Read(ref _state);
        int count = GetCount(state);

        // No waiting acquirers. Increment the low word without disturbing pending handoffs.
        if (count >= 0 && count <= MaxCount - releaseCount)
        {
            long observed = Interlocked.CompareExchange(ref _state, state + releaseCount, state);
            if (observed == state)
                return count;

            state = observed;
        }

        return ReleaseSlow(state, releaseCount);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private int ReleaseSlow(long state, int releaseCount)
    {
        while (true)
        {
            int count = GetCount(state);
            int pending = GetPendingHandoffs(state);
            int available = count > 0 ? count : 0;

            if (releaseCount > MaxCount - available)
                throw new SemaphoreFullException();

            int handoffs = Math.Min(releaseCount, -Math.Min(count, 0));
            bool direct = releaseCount == 1 && CanHandoffDirectly(state);
            long updated = Compose(count + releaseCount, pending + (direct ? 0 : handoffs));
            long observed = Interlocked.CompareExchange(ref _state, updated, state);

            if (observed != state)
            {
                state = observed;
                continue;
            }

            if (direct)
                ReleaseFinalWaiter();
            else if (handoffs != 0 && pending == 0)
                DrainWaiters(handoffs);

            return available;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryTakePermit()
    {
        long state = Volatile.Read(ref _state);

        while (GetCount(state) > 0)
        {
            long updated = state - 1;
            long observed = Interlocked.CompareExchange(ref _state, updated, state);

            if (observed == state)
                return true;

            state = observed;
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private long DecrementCount(long state)
    {
        while (true)
        {
            long updated = WithCount(state, GetCount(state) - 1);
            long observed = Interlocked.CompareExchange(ref _state, updated, state);

            if (observed == state)
                return updated;

            state = observed;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool CanHandoffDirectly(long state)
    {
        // A final overflow waiter still needs the queue consumer. Claim that
        // handoff in the release CAS so a new arrival cannot take its turn.
        return state == uint.MaxValue && Volatile.Read(ref _frontWaiter) is not null;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ReleaseFinalWaiter()
    {
        Waiter? waiter = Interlocked.Exchange(ref _frontWaiter, null);

        if (waiter is null)
        {
            AddHandoff();
            return;
        }

        if (waiter.TryGrant(this))
            return;

        waiter.MarkDequeued();
        if (IncrementCountOnly() <= 0)
            AddHandoff();
    }

    private void AddHandoff()
    {
        long state = Interlocked.Add(ref _state, _handoffUnit);

        if (GetPendingHandoffs(state) == 1)
            DrainWaiters(1);
    }

    private void DrainWaiters(int claimedHandoffs)
    {
        var spinner = new SpinWait();

        while (true)
        {
            int remaining = claimedHandoffs;

            while (remaining-- > 0)
            {
                Waiter? waiter = TakeFrontWaiter();

                if (waiter is null)
                {
                    while (!TryDequeueOverflow(out waiter) && (waiter = TakeFrontWaiter()) is null)
                        spinner.SpinOnce();
                }

                if (waiter!.TryGrant(this))
                    continue;

                waiter.MarkDequeued();
                // A canceled claim only needs a replacement waiter while an
                // unassigned waiter remains. Otherwise restore an available permit.
                if (IncrementCountOnly() <= 0)
                    remaining++;
            }

            // Subtract only the high word. Concurrent permit changes need no retry.
            long state = Interlocked.Add(ref _state, -((long)claimedHandoffs << 32));
            claimedHandoffs = GetPendingHandoffs(state);
            if (claimedHandoffs == 0)
                return;
        }
    }

    private int IncrementCountOnly()
    {
        long state = Volatile.Read(ref _state);

        while (true)
        {
            long observed = Interlocked.CompareExchange(ref _state, WithCount(state, GetCount(state) + 1), state);

            if (observed == state)
                return GetCount(state) + 1;

            state = observed;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Waiter? TakeFrontWaiter()
    {
        // Overflow handoffs usually have no front waiter. Avoid taking write
        // ownership of the state cache line for an already-empty slot.
        if (Volatile.Read(ref _frontWaiter) is null)
            return null;

        return Interlocked.Exchange(ref _frontWaiter, null);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private WaiterQueue CreateWaiterQueue()
    {
        WaiterQueue? queue = Volatile.Read(ref _waiterQueue);
        if (queue is not null)
            return queue;

        var created = new WaiterQueue();
        return Interlocked.CompareExchange(ref _waiterQueue, created, null) ?? created;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryDequeueOverflow(out Waiter? waiter)
    {
        WaiterQueue? queue = Volatile.Read(ref _waiterQueue);
        if (queue is not null && queue.Queue.TryDequeueSpinUntilLinked(out WaiterNode node))
        {
            // A delayed await must not retain the rest of the queue.
            node.Next = null;
            waiter = (Waiter)node;
            return true;
        }

        waiter = null;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int GetCount(long state) => unchecked((int)state);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int GetPendingHandoffs(long state) => (int)((ulong)state >> 32);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long WithCount(long state, int count) => (state & ~_countMask) | (uint)count;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long Compose(int count, int pendingHandoffs) => ((long)pendingHandoffs << 32) | (uint)count;
}
