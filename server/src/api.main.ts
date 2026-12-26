import 'reflect-metadata';
import {
  BadGatewayException,
  BadRequestException,
  Body,
  Controller,
  Get,
  HttpCode,
  Inject,
  Module,
  Param,
  Post,
  Sse,
  type MessageEvent,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { map, type Observable } from 'rxjs';
import { config } from './config.js';
import { Database } from './database.js';
import { DemoLimits } from './demo-limits.js';
import { LiveService } from './live.service.js';
import { OrdersService } from './orders.service.js';
import { isWorker } from './pipeline.js';

const ACTIONS = ['start', 'stop', 'crash'];

@Controller('api')
class ApiController {
  constructor(
    @Inject(OrdersService) private readonly orders: OrdersService,
    @Inject(LiveService) private readonly live: LiveService,
    @Inject(DemoLimits) private readonly limits: DemoLimits,
  ) {}

  @Post('orders')
  async place(@Body() body?: { count?: unknown }) {
    const count = body?.count ?? 1;
    if (typeof count !== 'number' || !Number.isInteger(count) || count < 1 || count > 50) {
      throw new BadRequestException('count must be an integer from 1 to 50');
    }
    this.limits.countAction();
    await this.limits.checkRoomFor(count);
    return this.orders.place(count);
  }

  @Get('orders')
  snapshot() {
    return this.orders.snapshot();
  }

  @Get('stats')
  stats() {
    return this.live.stats();
  }

  @Sse('live')
  stream(): Observable<MessageEvent> {
    return this.live.messages.pipe(map(({ type, data }) => ({ type, data })));
  }

  @Post('duplicates')
  @HttpCode(202)
  async duplicates() {
    this.limits.countAction();
    return { sent: await this.live.sendDuplicates(5) };
  }

  @Post('services/:name/:action')
  @HttpCode(202)
  async control(@Param('name') name: string, @Param('action') action: string) {
    if (!isWorker(name) || !ACTIONS.includes(action)) {
      throw new BadRequestException('Unknown service or action');
    }
    this.limits.countAction();
    const res = await fetch(`${config.supervisorUrl}/services/${name}/${action}`, {
      method: 'POST',
      signal: AbortSignal.timeout(3000),
    }).catch(() => null);
    if (!res?.ok) throw new BadGatewayException('The service supervisor is not reachable');
    return res.json();
  }
}

@Module({ controllers: [ApiController], providers: [Database, OrdersService, LiveService, DemoLimits] })
class ApiModule {}

const app = await NestFactory.create(ApiModule, { logger: ['error', 'warn'] });
app.enableShutdownHooks();
await app.get(Database).migrate();
const { retentionHours } = config.demo;
if (retentionHours > 0) {
  const prune = () =>
    app
      .get(OrdersService)
      .prune(retentionHours)
      .catch((error: Error) => console.error('[api] prune failed:', error.message));
  setInterval(prune, 10 * 60_000).unref();
}
await app.listen(config.apiPort);
console.log(`[api] listening on ${config.apiPort}`);
