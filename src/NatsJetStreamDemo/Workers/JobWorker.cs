using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NatsJetStreamDemo.Models;

namespace NatsJetStreamDemo.Workers;

// A BackgroundService is the natural home for the consumer. It creates the stream
// and durable consumer on startup, then pulls messages in a loop. Every running
// instance shares the "workers" consumer, so they compete for jobs and each runs once.
public class JobWorker(INatsJSContext js, ILogger<JobWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await js.CreateStreamAsync(new StreamConfig("JOBS", ["jobs.work"])
        {
            Retention = StreamConfigRetention.Workqueue, // a queue: acked messages are removed
            Storage = StreamConfigStorage.File           // durable: survives a restart
        }, ct);

        INatsJSConsumer consumer = await js.CreateOrUpdateConsumerAsync("JOBS", new ConsumerConfig("workers")
        {
            AckPolicy = ConsumerConfigAckPolicy.Explicit,
            AckWait = TimeSpan.FromSeconds(30), // must exceed your worst-case processing time
            MaxDeliver = 5                      // drop a poison message after 5 tries
        }, ct);

        logger.LogInformation("Worker ready. Waiting for jobs on 'jobs.work'...");

        await foreach (var msg in consumer.ConsumeAsync<Job>(cancellationToken: ct))
        {
            await ProcessAsync(msg.Data, ct);          // the side effect
            await msg.AckAsync(cancellationToken: ct); // then ack
        }
    }

    // Acknowledge the message AFTER the side effect, never before.
    // JetStream gives at-least-once delivery: if we crash before acking, the job is
    // redelivered. That means a job can run more than once, so this handler must be
    // idempotent in a real system.
    private async Task ProcessAsync(Job? job, CancellationToken ct)
    {
        if (job is null)
        {
            logger.LogWarning("Received a message with no payload, skipping.");
            return;
        }

        logger.LogInformation("Processing job {JobId}: {Payload}", job.Id, job.Payload);

        // Simulate real work (the "side effect": persist a result, call an API, etc.).
        await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

        logger.LogInformation("Finished job {JobId}", job.Id);
    }
}
