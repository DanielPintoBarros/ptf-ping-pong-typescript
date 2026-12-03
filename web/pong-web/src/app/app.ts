import { Component } from '@angular/core';
import { PongBoard } from './pongs/pong-board';

@Component({
  selector: 'app-root',
  imports: [PongBoard],
  templateUrl: './app.html',
  styleUrl: './app.css',
})
export class App {}
