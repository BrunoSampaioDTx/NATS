using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using NATS.Extensions.Microsoft.DependencyInjection;
using NATS.Net;
using NatsJetStreamDemo.Models;
using NatsJetStreamDemo.Workers;

var builder = WebApplication.CreateBuilder(args);

var natsUrl = builder.Configuration["Nats:Url"] ?? "nats://localhost:4222";

// AddNatsClient registers one multiplexed, self-reconnecting connection.
builder.Services.AddNatsClient(nats =>
    nats.ConfigureOptions(opts => opts with { Url = natsUrl }));

// Expose a JetStream context to inject anywhere.
builder.Services.AddSingleton(sp =>
    sp.GetRequiredService<INatsConnection>().CreateJetStreamContext());

// The worker creates the stream/consumer and processes jobs in the background.
builder.Services.AddHostedService<JobWorker>();

var app = builder.Build();

app.MapGet("/", () => "NATS JetStream demo is running. POST a job to /jobs.");

// With the JetStream context in DI, a Minimal API endpoint publishes in one call.
// Job is a plain record, and NATS.Net serializes it to JSON for you, so you work
// with typed messages. EnsureSuccess throws if the stream didn't store the message.
app.MapPost("/jobs", async (CreateJob request, INatsJSContext js, CancellationToken ct) =>
{
    var job = new Job(Guid.NewGuid(), request.Payload);

    PubAckResponse ack = await js.PublishAsync("jobs.work", job, cancellationToken: ct);
    ack.EnsureSuccess();

    return Results.Accepted($"/jobs/{job.Id}");
});

app.Run();
