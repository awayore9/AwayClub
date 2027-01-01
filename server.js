const app = require("express")(),
  http = require("http").createServer(app),
  io = new (require("socket.io").Server)(http, { maxHttpBufferSize: 500000 });
const auth = require("./lib/accounts"),
  social = require('./lib/social'),
  game = require("./lib/secret"),
  { randomBytes } = require("crypto");
app.use(require("express").static("public"));
app.use(
  "/fonts",
  require("express").static("node_modules/@fontsource/vazirmatn/files"),
);
const rooms = new Map(),
  online = new Map(),
  lobby = new Set();
function list() {
  const roomsOpen = [...rooms.values()]
    .filter((r) => r.open && r.stage === "wait" && r.players.size < 12)
    .map((r) => ({
      code: r.code,
      host: r.players.keys().next().value,
      count: r.players.size,
      mode:r.mode,
      ranked: r.ranked,
    }));
  for (const s of lobby)
    s.emit("list", { count: lobby.size, rooms: roomsOpen });
}
function update(r) {
  for (const [id, s] of r.players)
    s.emit("room", {
      code: r.code,
      open: r.open,
      ranked: r.ranked,
      mode:r.mode,
      stage: r.stage,
      players: [...r.players.keys()],
      voice: [...r.players].filter(([_, p]) => p.mic).map(([k]) => k),
      ...game.view(r, id),
    });
}
function leave(s) {
  const r = s.party;
  if (!r) return;
  s.party = null;
  s.mic = false;
  r.players.delete(s.user);
  if (!r.players.size) rooms.delete(r.code);
  else {
    if (r.stage !== "wait") game.reset(r);
    update(r);
  }
  list();
}
io.on("connection", (s) => {
  let busy = false,
    hits = 0;
  const timer = setInterval(() => (hits = 0), 1000);
  s.on("disconnect", () => {
    clearInterval(timer);
    leave(s);
    if (s.user) online.delete(s.user);
    lobby.delete(s);
    list();
  });
  s.on("act", async (action, d) => {
    try {
      if (++hits > 200) return s.disconnect();
      if (action === "auth" && !s.user && !busy) {
        busy = true;
        let name;
        try {
          name = await auth(s.handshake.address, d);
        } finally {
          busy = false;
        }
        if (!s.connected) return;
        if (online.has(name)) throw "active";
        if (lobby.size >= 50) throw "full";
        s.user = name;
        online.set(name, s);
        s.emit("me", name);
        social.attach(s,online);
        lobby.add(s);
        list();
        return;
      }
      if (!s.user) return;
      let r = s.party;
      if (!r) {
        if (action === "create") {
          let code;
          do {
            code = randomBytes(3).toString("hex").toUpperCase();
          } while (rooms.has(code));
          r = { code, mode:['Sync','Mono','Mirror','Ten'].includes(d.mode)?d.mode:'Secret', players: new Map(), open: !!d.open, ranked: !!d.ranked };
          game.reset(r);
          rooms.set(code, r);
        } else if (action === "join") r = rooms.get(d);
        else return;
        if (!r || r.stage !== "wait" || r.players.size >= 12) throw "missing";
        lobby.delete(s);
        r.players.set(s.user, s);
        s.party = r;
        update(r);
        list();
        return;
      }
      if (action === "leave") {
        if (lobby.size >= 50) throw "full";
        leave(s);
        lobby.add(s);
        s.emit("room", null);
        list();
        return;
      }
      if(action==='chat'){
        if(typeof d!=='string'||!d.trim()||d.length>240||Date.now()- (s.lastChat||0)<600)return;
        s.lastChat=Date.now();
        for(const p of r.players.values())p.emit('chat',s.user,d.trim());
        return;
      }
      if (action === "signal") {
        if (
          s.mic &&
          r.players.get(d.to)?.mic &&
          JSON.stringify(d).length < 20000
        )
          r.players.get(d.to).emit("signal", { from: s.user, msg: d.msg });
        return;
      }
      if (action === "mic") {
        s.mic = !!d;
        for (const p of r.players.values())
          p.emit(
            "voices",
            [...r.players.keys()].filter((k) => r.players.get(k).mic),
          );
        return;
      }
      const prev = r.stage;
      game.play(r, s.user, action, d);
      if(prev==='wait'&&action==='reset')return;
      if (prev !== r.stage) {
        if(r.stage==='show')social.award(r);
        update(r);
        list();
      } else
        for (const p of r.players.values())
          p.emit("progress", r.answers.size, r.answers.has(p.user));
    } catch (e) {
      s.emit("oops", typeof e === "string" ? e : "invalid");
    }
  });
});
http.listen(process.env.PORT || 3000);
