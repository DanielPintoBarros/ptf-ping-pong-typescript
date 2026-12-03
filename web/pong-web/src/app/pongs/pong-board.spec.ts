import { HttpErrorResponse } from '@angular/common/http';
import { type ComponentFixture, TestBed } from '@angular/core/testing';
import { of, throwError } from 'rxjs';
import type { Pong } from './pong';
import { POLL_INTERVAL_MS, PongBoard } from './pong-board';
import { PongsApi } from './pongs-api';

const pending: Pong = {
  id: '0b6e3f0a-2f8e-4a4f-9a51-6a3e1c9b7d22',
  pingId: '6f1c1a52-8d0e-4c43-9a3e-0d8b2b0f7d11',
  message: 'hello pong',
  status: 'PENDING_VALIDATION',
  validatedBy: null,
  validatedAt: null,
  createdAt: '2026-12-01T12:00:00.000Z',
};
const validated: Pong = { ...pending, status: 'VALIDATED', validatedBy: 'daniel', validatedAt: '2026-12-01T12:01:00.000Z' };

describe('PongBoard', () => {
  let fixture: ComponentFixture<PongBoard>;
  let el: HTMLElement;
  const api = { list: vi.fn(), validate: vi.fn() };

  async function setup(): Promise<void> {
    TestBed.configureTestingModule({
      imports: [PongBoard],
      providers: [
        { provide: PongsApi, useValue: api },
        { provide: POLL_INTERVAL_MS, useValue: 60_000 }, // only the initial read runs during the test
      ],
    });
    fixture = TestBed.createComponent(PongBoard);
    el = fixture.nativeElement as HTMLElement;
    fixture.detectChanges(); // first detection: triggers toObservable(filter) and the polling
    await fixture.whenStable();
  }

  const button = () => el.querySelector<HTMLButtonElement>(`[data-testid="pong-${pending.id}"] button`)!;

  async function typeName(name: string): Promise<void> {
    const input = el.querySelector<HTMLInputElement>('input[name="validatedBy"]')!;
    input.value = name;
    input.dispatchEvent(new Event('input'));
    await fixture.whenStable();
  }

  beforeEach(() => {
    localStorage.clear();
    api.list.mockReset().mockReturnValue(of([pending]));
    api.validate.mockReset();
  });

  it('starts by listing pending pongs', async () => {
    await setup();

    expect(api.list).toHaveBeenCalledWith('PENDING_VALIDATION');
    expect(el.textContent).toContain('hello pong');
    expect(el.textContent).toContain('PENDING_VALIDATION');
  });

  it('only allows validating after a name is entered', async () => {
    await setup();
    expect(button().disabled).toBe(true);

    await typeName('daniel');
    expect(button().disabled).toBe(false);
  });

  it('validates, shows the result and reloads the list', async () => {
    api.validate.mockReturnValue(of({ pong: validated, replayed: false }));
    await setup();
    await typeName('daniel');

    button().click();
    await fixture.whenStable();

    expect(api.validate).toHaveBeenCalledWith(pending.id, 'daniel');
    expect(el.querySelector('[role="status"]')?.textContent).toContain('validated');
    expect(api.list).toHaveBeenCalledTimes(2);
    expect(localStorage.getItem('pong-web:validated-by')).toBe('daniel');
  });

  it('tells the user when the validation was a replay', async () => {
    api.validate.mockReturnValue(of({ pong: validated, replayed: true }));
    await setup();
    await typeName('daniel');

    button().click();
    await fixture.whenStable();

    expect(el.querySelector('[role="status"]')?.textContent).toContain('no new event');
  });

  it('shows the server error message', async () => {
    api.validate.mockReturnValue(
      throwError(
        () => new HttpErrorResponse({ status: 404, error: { statusCode: 404, message: 'Pong not found' } }),
      ),
    );
    await setup();
    await typeName('daniel');

    button().click();
    await fixture.whenStable();

    expect(el.querySelector('[role="status"]')?.textContent).toContain('Pong not found');
  });

  it('switching the filter to "All" lists without a status', async () => {
    await setup();
    const select = el.querySelector<HTMLSelectElement>('select[name="filter"]')!;

    select.value = 'ALL';
    select.dispatchEvent(new Event('change'));
    await fixture.whenStable();

    expect(api.list).toHaveBeenLastCalledWith(undefined);
  });

  it('shows a connection error when pong is down', async () => {
    api.list.mockReturnValue(throwError(() => new HttpErrorResponse({ status: 0 })));
    await setup();

    expect(el.querySelector('[role="alert"]')?.textContent).toContain('port 3001');
  });
});