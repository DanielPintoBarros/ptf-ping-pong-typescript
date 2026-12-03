import {
  BadRequestException,
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  Param,
  Post,
  Query,
  Res,
} from '@nestjs/common';
import type { Response } from 'express';
import type { Ping } from '../ping.entity.js';
import { PingsService } from '../pings.service.js';
import { type CreatePing, createPingSchema, idempotencyKeySchema, type ListPingsQuery, listPingsQuerySchema, pingIdSchema } from './schemas/ping.schemas.js';

@Controller('pings')
export class PingsController {
  constructor(private readonly pings: PingsService) {}
  /**
   * 202 Accepted: the ping was recorded and the event will be published asynchronously.
   * Repeating with the same key returns the same ping with the header Idempotent-Replayed: true.
   */
  @Post()
  @HttpCode(HttpStatus.ACCEPTED)
  async create(
    @Headers('idempotency-key') rawKey: string | undefined,
    @Body({ schema: createPingSchema }) body: CreatePing,
    @Res({ passthrough: true }) res: Response,
  ): Promise<Ping> {
    const key = idempotencyKeySchema.safeParse(rawKey);
    if (!key.success) {
      throw new BadRequestException('Idempotency-Key header is required (8 to 255 characters)');
    }

    const { ping, created } = await this.pings.request(key.data, body.message);
    if (!created) res.setHeader('Idempotent-Replayed', 'true');
    return ping;
  }

  
  @Get()
  list(@Query({ schema: listPingsQuerySchema }) query: ListPingsQuery): Promise<Ping[]> {
    return this.pings.list(query.status);
  }

  @Get(':id')
  findOne(@Param('id', { schema: pingIdSchema }) id: string): Promise<Ping> {
    return this.pings.getById(id);
  }
}