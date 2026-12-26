import 'reflect-metadata';
import { fork, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import {
  BadRequestException,
  Controller,
  Get,
  HttpCode,
  Inject,
  Injectable,
  Module,
  Param,
  Post,
  type BeforeApplicationShutdown,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { config } from './config.js';
import { Database } from './database.js';
import { createKafka, ensureTopics } from './kafka.js';
import { isWorker, WORKERS, type WorkerName } from './pipeline.js';

export type WorkerState = 'starting' | 'running' | 'stopping' | 'stopped' | 'crashed';

/**
 * Runs each service as its own operating-system process, so that "stop" and
 * "crash" on the page are a real SIGTERM and a real SIGKILL, without giving any
 * container access to the Docker socket.
 */
@Injectable()
class Supervisor implements BeforeApplicationShutdown {
  private readonly children = new Map<WorkerName, ChildProcess>();
  private readonly states = new Map<WorkerName, WorkerState>(WORKERS.map((w) => [w, 'stopped']));
  private shuttingDown = false;

  status(): Record<string, WorkerState> {
    return Object.fromEntries(this.states);
  }

  start(name: WorkerName): void {
    if (this.children.has(name)) return;
    const child = fork(fileURLToPath(new URL('./worker.main.js', import.meta.url)), {
      env: { ...process.env, SERVICE: name },
    });
    this.children.set(name, child);
    this.states.set(name, 'starting');
    child.once('message', () => {
      if (this.states.get(name) === 'starting') this.states.set(name, 'running');
    });
    child.once('exit', (code, signal) => {
      this.children.delete(name);
      const asked = this.states.get(name) === 'stopping';
      this.states.set(name, asked ? 'stopped' : 'crashed');
      console.log(`[supervisor] ${name} exited (${signal ?? code})`);
      // On a shared demo the next visitor should not find a service somebody else stopped.
      // start() does nothing if it was started by hand in the meantime.
      if (config.demo.autoRestartMs > 0 && !this.shuttingDown) {
        setTimeout(() => !this.shuttingDown && this.start(name), config.demo.autoRestartMs);
      }
    });
  }

  stop(name: WorkerName): void {
    const child = this.children.get(name);
    if (!child) return;
    this.states.set(name, 'stopping');
    child.kill('SIGTERM');
  }

  crash(name: WorkerName): void {
    const child = this.children.get(name);
    if (!child) return;
    this.states.set(name, 'running');
    child.kill('SIGKILL');
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.shuttingDown = true;
    const exits = [...this.children.values()].map(
      (child) => new Promise((resolve) => child.once('exit', resolve)),
    );
    for (const name of this.children.keys()) this.stop(name);
    await Promise.all(exits);
  }
}

@Controller('services')
class SupervisorController {
  constructor(@Inject(Supervisor) private readonly supervisor: Supervisor) {}

  @Get()
  status() {
    return this.supervisor.status();
  }

  @Post(':name/:action')
  @HttpCode(202)
  act(@Param('name') name: string, @Param('action') action: string) {
    if (!isWorker(name)) throw new BadRequestException(`Unknown service ${name}`);
    if (action !== 'start' && action !== 'stop' && action !== 'crash') {
      throw new BadRequestException(`Unknown action ${action}`);
    }
    this.supervisor[action](name);
    return this.supervisor.status();
  }
}

@Module({ controllers: [SupervisorController], providers: [Supervisor, Database] })
class SupervisorModule {}

const app = await NestFactory.create(SupervisorModule, { logger: ['error', 'warn'] });
app.enableShutdownHooks();
await app.get(Database).migrate();
await ensureTopics(createKafka('supervisor'));
for (const name of WORKERS) app.get(Supervisor).start(name);
await app.listen(config.supervisorPort);
console.log(`[supervisor] listening on ${config.supervisorPort}`);
