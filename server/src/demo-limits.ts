import { HttpException, HttpStatus, Inject, Injectable } from '@nestjs/common';
import { config } from './config.js';
import { OrdersService } from './orders.service.js';

const tooMany = (message: string) => new HttpException({ message }, HttpStatus.TOO_MANY_REQUESTS);

/** Keeps one visitor from taking the shared demo away from the others. */
@Injectable()
export class DemoLimits {
  private windowStart = 0;
  private actions = 0;

  constructor(@Inject(OrdersService) private readonly orders: OrdersService) {}

  countAction(now = Date.now()): void {
    const { actionsPerMinute } = config.demo;
    if (actionsPerMinute === 0) return;
    if (now - this.windowStart >= 60_000) {
      this.windowStart = now;
      this.actions = 0;
    }
    if (++this.actions > actionsPerMinute) {
      throw tooMany('The demo is busy right now. Try again in a minute.');
    }
  }

  async checkRoomFor(count: number): Promise<void> {
    const { maxOpenOrders } = config.demo;
    if (maxOpenOrders === 0) return;
    if ((await this.orders.openCount()) + count > maxOpenOrders) {
      throw tooMany(`The demo holds up to ${maxOpenOrders} open orders. Let some ship first.`);
    }
  }
}
