using System.Collections.Concurrent;

var dataLoader = new ConcreteDataLoader<string, string>();

var task0 = FetchSomethingWithDataLoader("foo");
var task1 = FetchSomethingWithDataLoader("foo"); // intentional duplicate, to test deduplication behavior
var task2 = FetchSomethingWithDataLoader("bar");
var task3 = FetchSomethingWithDataLoader("buzz");

await Task.WhenAll(task0, task1, task2, task3);

Console.WriteLine("ALL DONE!");

async Task FetchSomethingWithDataLoader(string key)
{
    Console.WriteLine($"FETCHING ITEM {key}...");
    var item = await dataLoader.Load(key);
    Console.WriteLine($"FETCHED ITEM {key}");
}

public abstract class DataLoader<TId, TEntity>
    where TId : notnull
{
    private readonly TaskCompletionSource<IReadOnlyDictionary<TId, TEntity>> _batchLoad = new();
    private readonly ConcurrentDictionary<TId, Task<TEntity>> _cache = [];
    private Lock _batchTaskLock = new();
    public Task? _batchTask;
    public Task<TEntity> Load(TId id)
    {
        lock (_batchTaskLock)
            _batchTask ??= Trigger();

        return _cache.GetOrAdd(id, async _ =>
        {
            var batch = await _batchLoad.Task;
            return batch[id];
        });
    }

    private async Task Trigger()
    {
        await Task.Yield();
        var batch = await LoadBatch([.. _cache.Keys]);
        _batchLoad.SetResult(batch);
    }

    protected abstract Task<IReadOnlyDictionary<TId, TEntity>> LoadBatch(
        IReadOnlyList<TId> ids
    );
}

public sealed class ConcreteDataLoader<TId, TEntity> : DataLoader<TId, TEntity>
    where TId : notnull
{
    protected override async Task<IReadOnlyDictionary<TId, TEntity>> LoadBatch(IReadOnlyList<TId> ids)
    {
        await Task.Yield();
        Console.WriteLine($"BATCH LOADING FOR: {ids.Count} - {string.Join(", ", ids)}");
        return ids.ToDictionary(id => id, id => default(TEntity)!);
    }
}
