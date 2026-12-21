using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.Asyncs.Semaphores.Tests;

public sealed class SemaphoreRegressionTests
{
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(32)]
    [Arguments(129)]
    public async ValueTask Releasing_an_all_canceled_queue_restores_permits(int count, CancellationToken cancellationToken)
    {
        var semaphore = new AsyncSemaphore(0, count);
        using var cancellation = new CancellationTokenSource();
        Task<SemaphoreLease>[] pending = Enumerable.Range(0, count).Select(_ => semaphore.Acquire(cancellation.Token).AsTask()).ToArray();
        cancellation.Cancel();
        foreach (Task<SemaphoreLease> task in pending)
            await Assert.That(async () => await task).Throws<OperationCanceledException>();

        await Task.Run(() => semaphore.Release(count)).WaitAsync(TimeSpan.FromSeconds(5), cancellationToken: cancellationToken);
        await Assert.That(semaphore.CurrentCount).IsEqualTo(count);
        var leases = new SemaphoreLease[count];
        for (int i = 0; i < count; i++)
            await Assert.That(semaphore.TryAcquire(out leases[i])).IsTrue();
        foreach (SemaphoreLease lease in leases)
            lease.Dispose();
        await Assert.That(semaphore.CurrentCount).IsEqualTo(count);
    }

    [Test]
    public async ValueTask Multiple_permits_never_grant_one_waiter_twice(CancellationToken cancellationToken)
    {
        const int permits = 4;
        var semaphore = new AsyncSemaphore(permits);
        int holders = 0, violations = 0;
        await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < 5000; i++)
            {
                using SemaphoreLease lease = await semaphore.Acquire(cancellationToken: cancellationToken);
                if (Interlocked.Increment(ref holders) > permits)
                    Interlocked.Increment(ref violations);
                await Task.Yield();
                Interlocked.Decrement(ref holders);
            }
        }, cancellationToken: cancellationToken))).WaitAsync(TimeSpan.FromSeconds(15), cancellationToken: cancellationToken);
        await Assert.That(violations).IsEqualTo(0);
        await Assert.That(semaphore.CurrentCount).IsEqualTo(permits);
    }

    [Test]
    public async ValueTask Alternating_bursts_and_single_waiters_preserve_order_and_cancellation()
    {
        var semaphore = new AsyncSemaphore(1);
        for (int i = 0; i < 256; i++)
        {
            using var source = new CancellationTokenSource();
            SemaphoreLease holder = await semaphore.Acquire();
            ValueTask<SemaphoreLease> first = semaphore.Acquire();
            ValueTask<SemaphoreLease> canceled = semaphore.Acquire(source.Token);
            ValueTask<SemaphoreLease> last = semaphore.Acquire();
            source.Cancel();
            if ((i & 1) == 0)
                await ConsumeCanceled(canceled, source.Token);

            holder.Dispose();
            if (!first.IsCompletedSuccessfully || last.IsCompleted)
                throw new InvalidOperationException("Waiters were granted out of order.");
            (await first).Dispose();
            (await last).Dispose();

            if ((i & 1) != 0)
                await ConsumeCanceled(canceled, source.Token);

            holder = await semaphore.Acquire();
            ValueTask<SemaphoreLease> single = semaphore.Acquire();
            holder.Dispose();
            (await single).Dispose();
        }

        await Assert.That(semaphore.CurrentCount).IsEqualTo(1);

        static async ValueTask ConsumeCanceled(ValueTask<SemaphoreLease> pending, CancellationToken token)
        {
            try
            {
                (await pending).Dispose();
                throw new InvalidOperationException("Cancellation was lost.");
            }
            catch (OperationCanceledException exception) when (exception.CancellationToken == token)
            {
            }
        }
    }

    [Test]
    public async ValueTask Batch_release_preserves_count_when_capacity_is_exceeded()
    {
        var semaphore = new AsyncSemaphore(1, 4);
        await Assert.That(semaphore.Release(2)).IsEqualTo(1);
        await Assert.That(() => semaphore.Release(2)).Throws<SemaphoreFullException>();
        await Assert.That(() => semaphore.Release(int.MaxValue)).Throws<SemaphoreFullException>();
        await Assert.That(semaphore.CurrentCount).IsEqualTo(3);
        await Assert.That(semaphore.Release()).IsEqualTo(3);
    }

    [Test]
    public async ValueTask Concurrent_single_releases_cannot_exceed_maximum(CancellationToken cancellationToken)
    {
        var semaphore = new AsyncSemaphore(0, 1);
        int successes = 0;
        await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => Task.Run(() =>
        {
            try
            {
                if (semaphore.Release() != 0)
                    throw new InvalidOperationException("Unexpected previous permit count.");
                Interlocked.Increment(ref successes);
            }
            catch (SemaphoreFullException)
            {
            }
        }, cancellationToken)));

        await Assert.That(successes).IsEqualTo(1);
        await Assert.That(semaphore.CurrentCount).IsEqualTo(1);
    }
}
