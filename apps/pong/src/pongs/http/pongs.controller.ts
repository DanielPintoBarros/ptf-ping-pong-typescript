import { Body, Controller, Get, HttpCode, HttpStatus, Param, Post, Query, Res } from '@nestjs/common';
import type { Response } from 'express';
import type { Pong } from '../pong.entity.js';
import { PongsService } from '../pongs.service.js';
import {
  type ListPongsQuery,
  listPongsQuerySchema,
  pongIdSchema,
  type ValidatePong,
  validatePongSchema,
} from './schemas/pongs.schemas.js';


@Controller('pongs')
export class PongsController {
  constructor(private readonly pongs: PongsService) {}

  @Get()
  list(@Query({ schema: listPongsQuerySchema }) query: ListPongsQuery): Promise<Pong[]> {
    return this.pongs.list(query.status);
  }

  @Get(':id')
  findOne(@Param('id', { schema: pongIdSchema }) id: string): Promise<Pong> {
    return this.pongs.getById(id);
  }

  /** 200: this is an action, not a new resource. Repeating returns the same pong with Idempotent-Replayed: true. */
  @Post(':id/validate')
  @HttpCode(HttpStatus.OK)
  async validate(
    @Param('id', { schema: pongIdSchema }) id: string,
    @Body({ schema: validatePongSchema }) body: ValidatePong,
    @Res({ passthrough: true }) res: Response,
  ): Promise<Pong> {
    const { pong, changed } = await this.pongs.validate(id, body.validatedBy);
    if (!changed) res.setHeader('Idempotent-Replayed', 'true');
    return pong;
  }
}