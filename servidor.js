// Flavinho Jogos — servidor do 1 contra 1 online por código de sala.
// Sem dependências: só Node.js (versão 14 ou mais nova).
// Como rodar: node flavinho-servidor.js   (Render e Railway usam a variável PORT sozinhos)
//
// Protocolo (cada mensagem é um JSON de texto por WebSocket):
//   cliente -> servidor: duel-create {name}        cria a sala e recebe um código de 6 dígitos
//   servidor -> cliente: duel-code {code}
//   cliente -> servidor: duel-join {name, code}    entra na sala pelo código
//   servidor -> cliente: duel-erro {motivo}        código inexistente ou sala já cheia
//   servidor -> cliente: duel-pareado {oponente:{id,nome}}   os dois entraram na sala
//   cliente -> servidor: duel-pronto               tocou em PLAY MATCH
//   servidor -> cliente: duel-start {selfId, slot, oponente:{id,nome}}   começa quando os dois estão prontos
//                        slot 0 gera o mapa e envia duel-mapa; slot 1 espera o mapa
//   cliente -> servidor: duel-mapa, duel-state, duel-action, duel-damage, duel-dead
//                        são repassadas para o adversário, acrescentando "from"
//   servidor -> cliente: duel-left                 o adversário saiu
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const REPASSAR = new Set(['duel-mapa', 'duel-state', 'duel-action', 'duel-damage', 'duel-dead']);
const MAX_FRAME = 1024 * 1024;

let proximoId = 1;
const esperas = new Map();   // código de 6 dígitos -> conexão que criou a sala
let salas = 0;

function novoCodigo() {
  for (;;) {
    const c = String(Math.floor(100000 + Math.random() * 900000));
    if (!esperas.has(c)) return c;
  }
}
function pidLimpo(p) {
  return String(p || '').replace(/[^A-Za-z0-9_-]/g, '').slice(0, 40);
}
function nomeLimpo(n) {
  return String(n || 'Jogador').replace(/[<>]/g, '').slice(0, 18) || 'Jogador';
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Flavinho Jogos 1v1: servidor no ar. Conecte por WebSocket.');
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  new Conexao(socket);
});

class Conexao {
  constructor(socket) {
    this.socket = socket;
    this.id = proximoId++;
    this.nome = 'Jogador';
    this.sala = null;
    this.pid = '';              // id persistente do jogador (guardado no aparelho)
    this.codigo = null;          // código da sala que esta conexão criou (enquanto espera)
    this.buf = Buffer.alloc(0);
    this.partes = [];            // pedaços de uma mensagem fragmentada
    this.tamanhoPartes = 0;
    this.vivo = true;
    socket.setNoDelay(true);
    socket.on('data', d => this.receber(d));
    socket.on('end', () => { this.sair(); socket.end(); });
    socket.on('close', () => this.sair());
    socket.on('error', () => this.sair());
  }

  // lê quadros WebSocket (mascarados, como o navegador envia)
  receber(d) {
    this.buf = Buffer.concat([this.buf, d]);
    for (;;) {
      if (this.buf.length < 2) return;
      const op = this.buf[0] & 0x0f;
      const fin = (this.buf[0] & 0x80) !== 0;
      const masked = (this.buf[1] & 0x80) !== 0;
      let len = this.buf[1] & 0x7f;
      let off = 2;
      if (len === 126) {
        if (this.buf.length < 4) return;
        len = this.buf.readUInt16BE(2); off = 4;
      } else if (len === 127) {
        if (this.buf.length < 10) return;
        len = Number(this.buf.readBigUInt64BE(2)); off = 10;
      }
      if (len > MAX_FRAME) { this.fechar(); return; }
      const cabeca = off + (masked ? 4 : 0);
      if (this.buf.length < cabeca + len) return;
      const payload = Buffer.from(this.buf.slice(cabeca, cabeca + len));
      if (masked) {
        const mascara = this.buf.slice(off, off + 4);
        for (let i = 0; i < payload.length; i++) payload[i] ^= mascara[i % 4];
      }
      this.buf = this.buf.slice(cabeca + len);
      if (op === 0x8) { this.fechar(); return; }
      if (op === 0x9) { this.quadro(0xA, payload); continue; }
      if (op === 0x1 || op === 0x0) {
        // o navegador manda mensagens grandes em pedaços: junta até o quadro FIN
        this.partes.push(payload);
        this.tamanhoPartes += payload.length;
        if (this.tamanhoPartes > MAX_FRAME) { this.fechar(); return; }
        if (fin) {
          const todo = Buffer.concat(this.partes);
          this.partes = []; this.tamanhoPartes = 0;
          this.mensagem(todo.toString('utf8'));
        }
      }
    }
  }

  quadro(op, dados) {
    if (!this.vivo) return;
    const n = dados.length;
    let cab;
    if (n < 126) { cab = Buffer.alloc(2); cab[1] = n; }
    else if (n < 65536) { cab = Buffer.alloc(4); cab[1] = 126; cab.writeUInt16BE(n, 2); }
    else { cab = Buffer.alloc(10); cab[1] = 127; cab.writeBigUInt64BE(BigInt(n), 2); }
    cab[0] = 0x80 | op;
    this.socket.write(Buffer.concat([cab, dados]));
  }

  enviar(obj) {
    this.quadro(0x1, Buffer.from(JSON.stringify(obj), 'utf8'));
  }

  fechar() {
    if (!this.vivo) return;
    try { this.quadro(0x8, Buffer.alloc(0)); } catch (_) {}
    this.socket.end();
    this.sair();
  }

  sair() {
    if (this.codigo && esperas.get(this.codigo) === this) esperas.delete(this.codigo);
    this.codigo = null;
    this.vivo = false;
    if (this.sala) {
      const outro = this.sala.outro(this);
      this.sala = null;
      if (outro && outro.vivo) { outro.sala = null; outro.enviar({ type: 'duel-left' }); }
      salas = Math.max(0, salas - 1);
    }
  }

  mensagem(texto) {
    let msg;
    try { msg = JSON.parse(texto); } catch (_) { return; }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'duel-create') {
      if (this.sala || this.codigo) return;
      this.nome = nomeLimpo(msg.name); this.pid = pidLimpo(msg.pid);
      const codigo = novoCodigo();
      this.codigo = codigo;
      esperas.set(codigo, this);
      this.enviar({ type: 'duel-code', code: codigo });
      return;
    }

    if (msg.type === 'duel-join') {
      if (this.sala || this.codigo) return;
      const codigo = String(msg.code || '').replace(/\D/g, '');
      const dono = esperas.get(codigo);
      if (!dono || dono === this || !dono.vivo || dono.sala) {
        this.enviar({ type: 'duel-erro', motivo: 'codigo' });
        return;
      }
      esperas.delete(codigo);
      dono.codigo = null;
      this.nome = nomeLimpo(msg.name); this.pid = pidLimpo(msg.pid);
      new Sala(dono, this);
      salas++;
      console.log('sala', salas, 'codigo', codigo, 'jogadores', dono.id, this.id);
      return;
    }

    if (msg.type === 'duel-pronto') {
      if (this.sala) this.sala.pronto(this);
      return;
    }

    if (REPASSAR.has(msg.type) && this.sala) {
      const outro = this.sala.outro(this);
      if (outro && outro.vivo) {
        msg.from = this.id;
        outro.enviar(msg);
      }
    }
  }
}

class Sala {
  constructor(a, b) {
    this.a = a;
    this.b = b;
    this.prontos = new Set();
    a.sala = this;
    b.sala = this;
    a.enviar({ type: 'duel-pareado', oponente: { id: b.id, nome: b.nome, pid: b.pid } });
    b.enviar({ type: 'duel-pareado', oponente: { id: a.id, nome: a.nome, pid: a.pid } });
  }
  // a partida só começa quando os dois tocam em PLAY MATCH
  pronto(c) {
    if (c !== this.a && c !== this.b) return;
    this.prontos.add(c);
    if (this.prontos.size === 2 && this.a.vivo && this.b.vivo) {
      this.a.enviar({ type: 'duel-start', selfId: this.a.id, slot: 0, oponente: { id: this.b.id, nome: this.b.nome, pid: this.b.pid } });
      this.b.enviar({ type: 'duel-start', selfId: this.b.id, slot: 1, oponente: { id: this.a.id, nome: this.a.nome, pid: this.a.pid } });
    }
  }
  outro(c) { return c === this.a ? this.b : c === this.b ? this.a : null; }
}

server.listen(PORT, () => console.log('Flavinho 1v1 rodando na porta ' + PORT));
