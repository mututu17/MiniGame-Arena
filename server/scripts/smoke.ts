/**
 * 서버 스모크 테스트 — 임의 포트로 서버를 띄우고 봇들이 실제 프로토콜로 플레이한다.
 * 방 생성 → 잘못된 코드/정원 초과 거부 → 초대 링크로 참가 → 대전 → 서버 판정 → 재경기
 * → 게임 중 재접속(같은 자리 복귀) → 유예 시간 초과 시 부전승 → 다른 탭 접속(자리 이전) → 빈 방 유지/삭제
 * 실행: npm run smoke
 */
import { randomBytes } from 'node:crypto';
import { io, type Socket } from 'socket.io-client';
import type {
  ClientToServerEvents,
  Notice,
  RoomState,
  ServerToClientEvents,
  SpinTopState,
} from '@arena/shared';
import { startServer } from '../src/app';

type Bot = Socket<ServerToClientEvents, ClientToServerEvents>;

const GRACE_MS = 1500;
const EMPTY_TTL_MS = 2000;
const server = await startServer({ port: 0, corsOrigin: '*', reconnectGraceMs: GRACE_MS, emptyRoomTtlMs: EMPTY_TTL_MS });
const url = `http://localhost:${server.port}`;
const newClientId = () => randomBytes(9).toString('hex');
const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

function connect(): Promise<Bot> {
  const socket: Bot = io(url, { transports: ['websocket'], forceNew: true });
  return new Promise((resolve, reject) => {
    socket.once('connect', () => resolve(socket));
    socket.once('connect_error', reject);
  });
}

function waitFor<T>(bot: Bot, event: 'room:update' | 'room:notice' | 'room:left', match: (v: T) => boolean = () => true, timeoutMs = 8000): Promise<T> {
  return new Promise((resolve, reject) => {
    const handler = (value: T) => {
      if (!match(value)) return;
      clearTimeout(timer);
      bot.off(event, handler as never);
      resolve(value);
    };
    const timer = setTimeout(() => {
      bot.off(event, handler as never);
      reject(new Error(`${event} 대기 시간 초과`));
    }, timeoutMs);
    bot.on(event, handler as never);
  });
}

const waitForRoom = (bot: Bot, match: (r: RoomState) => boolean, timeoutMs?: number) =>
  waitFor<RoomState>(bot, 'room:update', match, timeoutMs);

function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

const ok = (message: string) => console.log(`  ✔ ${message}`);

try {
  const a = await connect();
  const b = await connect();
  const idA = newClientId();
  const idB = newClientId();

  const created = await a.emitWithAck('room:create', { nickname: '봇A', gameId: 'spintop', clientId: idA });
  assert(created.ok, '방 생성 실패');
  const code = created.data.room.code;
  const playerA = created.data.playerId;
  assert(/^\d{4}$/.test(code), `방 코드가 숫자 4자리가 아님: ${code}`);
  ok(`방 생성 (코드 ${code})`);

  const wrong = await b.emitWithAck('room:join', { nickname: '봇B', code: '0000', clientId: idB });
  assert(!wrong.ok, '존재하지 않는 코드가 허용됨');
  ok(`잘못된 코드 거부: "${wrong.error}"`);

  const joined = await b.emitWithAck('room:join', {
    nickname: '봇B',
    code: `http://192.168.0.2:5173/?room=${code}`,
    clientId: idB,
  });
  assert(joined.ok && joined.data.room.players.length === 2, '초대 링크로 참가 실패');
  const playerB = joined.data.playerId;
  ok('초대 링크 전체를 코드로 붙여넣어도 참가');

  const third = await connect();
  const full = await third.emitWithAck('room:join', { nickname: '봇C', code, clientId: newClientId() });
  assert(!full.ok, '3번째 플레이어가 입장함');
  third.disconnect();
  ok(`정원 초과 거부: "${full.error}"`);

  let latest: SpinTopState | null = null;
  a.on('game:state', (payload) => {
    if (payload.gameId === 'spintop') latest = payload.state;
  });

  const playing = waitForRoom(a, (r) => r.status === 'playing');
  a.emit('room:ready', true);
  b.emit('room:ready', true);
  await playing;
  ok('둘 다 준비 → 카운트다운 → 게임 시작');

  // 봇A: 상대를 쫓아가며 가까우면 돌진. 봇B: 가만히 있음
  const brain = setInterval(() => {
    const state = latest as SpinTopState | null;
    const me = state?.players.find((p) => p.id === playerA);
    const rival = state?.players.find((p) => p.id !== playerA);
    if (!me || !rival) return;
    const dx = rival.x - me.x;
    const dy = rival.y - me.y;
    const len = Math.hypot(dx, dy) || 1;
    a.emit('game:input', { gameId: 'spintop', input: { x: dx / len, y: dy / len, dash: me.cooldown === 0 && len < 220 } });
  }, 100);
  const finished = await waitForRoom(a, (r) => r.status === 'finished', 75_000);
  clearInterval(brain);
  const result = finished.lastResult;
  assert(result, '결과가 없음');
  const winner = finished.players.find((p) => p.id === result.winnerId);
  ok(`서버 판정: ${winner ? `${winner.nickname} 승리` : '무승부'} (${result.reason})`);

  const rematch = waitForRoom(a, (r) => r.status === 'playing' && r.round === 2);
  a.emit('room:ready', true);
  b.emit('room:ready', true);
  await rematch;
  ok('재경기 시작 (라운드 2)');

  // 게임 중 B 연결 끊김 → 자리 유지 → 같은 clientId 로 재접속하면 같은 자리로 복귀
  const offline = waitForRoom(a, (r) => r.players.some((p) => p.id === playerB && !p.connected));
  b.disconnect();
  const whileOffline = await offline;
  assert(whileOffline.status === 'playing', '연결이 끊기자마자 게임이 끝남');
  const b2 = await connect();
  const resumed = await b2.emitWithAck('room:join', { nickname: '봇B', code, clientId: idB });
  assert(resumed.ok && resumed.data.playerId === playerB, '재접속했는데 다른 플레이어로 들어감');
  assert(resumed.data.room.status === 'playing', '재접속 후 게임이 이어지지 않음');
  ok('게임 중 연결 끊김 → 같은 자리로 재접속, 게임 계속');

  // 유예 시간 안에 돌아오지 않으면 부전승
  const forfeit = waitForRoom(a, (r) => r.status === 'waiting' && r.players.length === 1, GRACE_MS + 4000);
  b2.disconnect();
  const afterForfeit = await forfeit;
  assert(afterForfeit.lastResult?.reason === 'forfeit' && afterForfeit.lastResult.winnerId === playerA, '부전승 처리 안 됨');
  ok(`재접속 유예(${GRACE_MS / 1000}초) 초과 → 부전승 + 대기실 복귀`);

  // A 와 같은 clientId 를 가진 다른 탭 → 자리 이전, 기존 탭은 room:left
  const tab2 = await connect();
  const kicked = waitFor<Notice>(a, 'room:left');
  const takeover = await tab2.emitWithAck('room:join', { nickname: '봇A', code, clientId: idA });
  assert(takeover.ok && takeover.data.playerId === playerA, '다른 탭이 같은 자리를 이어받지 못함');
  await kicked;
  const winsKept = takeover.data.room.players.find((p) => p.id === playerA)?.wins ?? 0;
  assert(winsKept >= 1, '전적이 유지되지 않음');
  ok(`같은 플레이어가 다른 탭에서 접속 → 자리·전적(${winsKept}승) 이전, 이전 탭은 방에서 나감`);

  // 모두 나가도 빈 방은 잠시 유지 → 초대 링크로 늦게 와도 입장 가능
  tab2.emit('room:leave');
  await delay(300);
  const late = await connect();
  const lateJoin = await late.emitWithAck('room:join', { nickname: '늦은봇', code, clientId: newClientId() });
  assert(lateJoin.ok, '빈 방이 바로 삭제됨');
  ok('모두 나간 직후에도 같은 코드로 입장 가능');
  late.emit('room:leave');
  await delay(EMPTY_TTL_MS + 500);
  const tooLate = await late.emitWithAck('room:join', { nickname: '늦은봇', code, clientId: newClientId() });
  assert(!tooLate.ok, '빈 방이 삭제되지 않음');
  ok(`빈 방은 ${EMPTY_TTL_MS / 1000}초 뒤 삭제`);

  for (const bot of [a, tab2, late]) bot.disconnect();
  console.log('\nSMOKE TEST PASSED');
  process.exit(0);
} catch (err) {
  console.error('\nSMOKE TEST FAILED:', err);
  process.exit(1);
}
