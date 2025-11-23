"""Click CLI with Rich-formatted output."""

from __future__ import annotations

import asyncio
import importlib
import sys

import click
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

console = Console()


def _import_app(app_path: str):
    """Import a TaskQueue instance from 'module:attribute' path."""
    if ":" not in app_path:
        raise click.BadParameter(
            f"App path must be in 'module:attribute' format, got '{app_path}'"
        )
    # Add cwd to sys.path so user modules can be found
    if "" not in sys.path:
        sys.path.insert(0, "")

    module_path, attr_name = app_path.rsplit(":", 1)
    module = importlib.import_module(module_path)
    app = getattr(module, attr_name)
    return app


@click.group()
def cli():
    """ap-taskqueue: A lightweight distributed task queue."""


@cli.command()
@click.option("--queues", "-q", default="default", help="Comma-separated list of queues")
@click.option("--concurrency", "-c", default=4, type=int, help="Number of concurrent workers")
@click.option("--app", "-A", "app_path", required=True, help="App instance (module:attribute)")
def worker(queues: str, concurrency: int, app_path: str):
    """Start a task queue worker."""
    from taskqueue.worker.worker import Worker

    app = _import_app(app_path)
    queue_list = [q.strip() for q in queues.split(",")]

    panel = Panel(
        f"[bold green]Queues:[/] {', '.join(queue_list)}\n"
        f"[bold green]Concurrency:[/] {concurrency}\n"
        f"[bold green]App:[/] {app_path}",
        title="[bold]ap-taskqueue Worker[/]",
        border_style="blue",
    )
    console.print(panel)

    w = Worker(app=app, queues=queue_list, concurrency=concurrency)
    w.start()


@cli.command()
@click.argument("queue", required=False)
@click.option("--app", "-A", "app_path", required=True, help="App instance (module:attribute)")
def inspect(queue: str | None, app_path: str):
    """Inspect queue depths and worker status."""
    app = _import_app(app_path)

    async def _inspect():
        await app.broker.connect()

        table = Table(title="Queue Status")
        table.add_column("Queue", style="cyan")
        table.add_column("Depth", justify="right", style="green")

        if queue:
            depth = await app.broker.queue_length(queue)
            table.add_row(queue, str(depth))
        else:
            raw = await app.broker.redis.smembers(f"{app.broker.PREFIX}:queues")
            queue_names = sorted(q.decode() if isinstance(q, bytes) else q for q in raw)
            if not queue_names:
                queue_names = ["default"]
            for q in queue_names:
                depth = await app.broker.queue_length(q)
                table.add_row(q, str(depth))

        console.print(table)

        workers = await app.broker.get_workers()
        if workers:
            wtable = Table(title="Workers")
            wtable.add_column("ID", style="cyan")
            wtable.add_column("Hostname")
            wtable.add_column("Concurrency", justify="right")
            wtable.add_column("Queues")
            for w in workers:
                wtable.add_row(
                    w.get("id", "?"),
                    w.get("hostname", "?"),
                    str(w.get("concurrency", "?")),
                    w.get("queues", "?"),
                )
            console.print(wtable)
        else:
            console.print("[yellow]No active workers[/]")

        await app.broker.close()

    asyncio.run(_inspect())


@cli.command()
@click.argument("queue")
@click.option("--app", "-A", "app_path", required=True, help="App instance (module:attribute)")
def purge(queue: str, app_path: str):
    """Purge all messages from a queue."""
    app = _import_app(app_path)

    if not click.confirm(f"Purge all messages from queue '{queue}'?"):
        console.print("[yellow]Aborted[/]")
        return

    async def _purge():
        await app.broker.connect()
        count = await app.broker.purge(queue)
        console.print(f"[green]Purged {count} messages from '{queue}'[/]")
        await app.broker.close()

    asyncio.run(_purge())


@cli.command("retry-dlq")
@click.option("--app", "-A", "app_path", required=True, help="App instance (module:attribute)")
def retry_dlq(app_path: str):
    """Re-enqueue all tasks from the dead letter queue."""
    from taskqueue.queue.dlq import DeadLetterQueue

    app = _import_app(app_path)

    async def _retry():
        await app.broker.connect()
        dlq = DeadLetterQueue(app.broker.redis)

        raw = await app.broker.redis.smembers(f"{app.broker.PREFIX}:queues")
        queue_names = [q.decode() if isinstance(q, bytes) else q for q in raw]

        total = 0
        for q in queue_names:
            count = await dlq.retry_all(q, app.broker)
            total += count

        console.print(f"[green]Re-enqueued {total} tasks from DLQ[/]")
        await app.broker.close()

    asyncio.run(_retry())


if __name__ == "__main__":
    cli()
