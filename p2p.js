/* ตัวเชื่อมเล่นด้วยกันสำหรับเวอร์ชันเว็บ (GitHub Pages)
   ทางหลัก: PeerJS ต่อเครื่องผู้เล่นถึงกันตรงๆ หัวหน้าห้องได้รหัสห้อง 5 ตัว เพื่อนพิมพ์รหัสเพื่อเข้าร่วม
   ทางสำรอง: ถ้าต่อตรงไม่ได้ (เน็ตมือถือ/เน็ตบริษัทบางเจ้า) ส่งข้อมูลผ่านเซิร์ฟเวอร์ MQTT สาธารณะแทน
   ทำหน้าที่แทน claude.use('room') ด้วยคำสั่งชุดเดียวกัน: presence, emit, on, onPeers
   หัวหน้าห้องเป็นศูนย์กลาง ข้อมูลจากเพื่อนแต่ละคนผ่านหัวหน้าห้องไปถึงคนอื่น */
(()=>{
 const PJS='https://cdn.jsdelivr.net/npm/peerjs@1.5.4/dist/peerjs.min.js',MQJS='https://cdn.jsdelivr.net/npm/mqtt@5.10.1/dist/mqtt.min.js';
 const PFX='thanrod-v1-',RPFX='zombi-v1/',AB='ABCDEFGHJKMNPQRSTUVWXYZ23456789';
 const BROKERS=['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://test.mosquitto.org:8081'];
 const ICE={iceServers:[{urls:['stun:stun.l.google.com:19302','stun:stun1.l.google.com:19302']},{urls:'stun:stun.cloudflare.com:3478'},
  {urls:['turn:eu-0.turn.peerjs.com:3478','turn:us-0.turn.peerjs.com:3478'],username:'peerjs',credential:'peerjsp'}]};
 let peer=null,me='local',code=null,role=null,hc=null,pres={},hs=[],ls={},via=null;
 let mq=null,rq=[],rTimer=0;const relayG=new Map();
 const conns=new Map(),others=new Map();
 const T={forceRelay:false,brokers:null};
 const load=(src,g)=>window[g]?Promise.resolve():new Promise((ok,no)=>{const s=document.createElement('script');s.src=src;s.onload=ok;s.onerror=()=>no(new Error('โหลดตัวเชื่อมต่อไม่ได้ ตรวจอินเทอร์เน็ตแล้วลองใหม่'));document.head.appendChild(s)});
 const rid=()=>'r-'+Math.random().toString(36).slice(2,10);
 const snap=()=>[{peer:me,isMe:true,sameTab:true,kind:'viewer',presence:pres,updatedAt:Date.now()},...others.values()];
 const fire=()=>{const p=snap();for(const h of hs)try{h({peers:p,joined:[],left:[],updated:[]})}catch(e){}};
 const deliver=(topic,data,from)=>{for(const h of ls[topic]||[])try{h({topic,data,peer:from,isMe:false,sameTab:false,kind:'viewer'})}catch(e){}};
 const setOther=(id,p)=>{others.set(id,{peer:id,isMe:false,sameTab:false,kind:'viewer',presence:p||{},updatedAt:Date.now()});fire()};
 const drop=id=>{if(others.delete(id))fire()};
 /* ---------- ทางสำรอง: MQTT ---------- */
 const tUp=()=>RPFX+code+'/up',tDn=()=>RPFX+code+'/down';
 function mqConnect(i=0){const L=T.brokers||BROKERS;return load(MQJS,'mqtt').then(()=>new Promise((ok,no)=>{if(i>=L.length)return no(new Error('เชื่อมต่อเซิร์ฟเวอร์ส่งต่อไม่ได้'));
  const c=mqtt.connect(L[i],{clientId:'zb_'+Math.random().toString(36).slice(2,12),clean:true,connectTimeout:6000,reconnectPeriod:2000,keepalive:30});let done=0;
  c.on('connect',()=>{if(!done){done=1;ok(c)}});c.on('error',()=>{});
  setTimeout(()=>{if(!done){done=1;try{c.end(true)}catch(e){}mqConnect(i+1).then(ok,no)}},6500)}))}
 // รวมข้อความแล้วส่งทุก 0.1 วิ เก็บสถานะผู้เล่นล่าสุดของแต่ละคนไว้อันเดียว เพื่อไม่ให้ส่งถี่เกินไป
 function rsend(m){if(!mq)return;if(m.t==='p'){const k=m.peer||me;rq=rq.filter(x=>!(x.t==='p'&&(x.peer||me)===k))}rq.push(m);if(!rTimer)rTimer=setTimeout(rflush,100)}
 function rflush(){rTimer=0;if(!mq||!rq.length)return;const b=rq;rq=[];try{mq.publish(role==='host'?tDn():tUp(),JSON.stringify({f:me,b}),{qos:0})}catch(e){}}
 function onRelay(topic,buf){let o;try{o=JSON.parse(buf.toString())}catch(e){return}if(!o||!Array.isArray(o.b)||typeof o.f!=='string'||o.f===me)return;
  if(role==='host'&&topic===tUp()){const id=o.f,fresh=!relayG.has(id);relayG.set(id,Date.now());
   if(fresh){rsend({t:'p',peer:me,pres});for(const x of others.values())rsend({t:'p',peer:x.peer,pres:x.presence})}
   for(const m of o.b){if(m&&m.t==='bye'){gone(id);return}onHostMsg(id,m)}}
  else if(role==='guest'&&topic===tDn()){for(const m of o.b)onGuestMsg(m)}}
 async function relayOn(){if(mq)return;const c=await mqConnect();if(!role){try{c.end(true)}catch(e){}return}mq=c;mq.on('message',onRelay);
  await new Promise(ok=>mq.subscribe(role==='host'?tUp():tDn(),{qos:0},()=>ok()))}
 /* ---------- ส่งต่อข้อความ ---------- */
 const toGuests=(m,skip)=>{for(const[id,c]of conns)if(id!==skip&&c.open)try{c.send(m)}catch(e){}if(relayG.size)rsend(m)};
 function gone(id){conns.delete(id);relayG.delete(id);drop(id);toGuests({t:'bye',peer:id})}
 function onHostMsg(id,m){if(!m||typeof m!=='object')return;
  if(m.t==='p'){setOther(id,m.pres);toGuests({t:'p',peer:id,pres:m.pres},id)}
  else if(m.t==='e'&&typeof m.topic==='string'){deliver(m.topic,m.data,id);toGuests({t:'e',topic:m.topic,data:m.data,peer:id},id)}}
 function onGuestMsg(m){if(!m||typeof m!=='object'||m.peer===me)return;
  if(m.t==='p')setOther(m.peer,m.pres);else if(m.t==='e'&&typeof m.topic==='string')deliver(m.topic,m.data,m.peer);else if(m.t==='bye')drop(m.peer)}
 function toHost(m){if(via==='direct'&&hc&&hc.open)try{hc.send(m)}catch(e){}else if(via==='relay')rsend(m)}
 // ลบคนที่เงียบไปนาน (ทางสำรองไม่มีสัญญาณบอกตอนหลุด)
 function sweep(){const t=Date.now();
  if(role==='host')for(const[id,s]of relayG)if(t-s>10000)gone(id);
  if(role==='guest'&&via==='relay')for(const[id,o]of others)if(t-o.updatedAt>10000)drop(id)}
 function reset(){if(mq&&role==='guest'&&via==='relay'){rq=[{t:'bye'}];rflush()}
  if(mq&&role==='host'){rq=[{t:'bye',peer:me}];rflush()}
  try{peer&&peer.destroy()}catch(e){}peer=null;hc=null;
  const m=mq;mq=null;if(m)setTimeout(()=>{try{m.end(true)}catch(e){}},300);clearTimeout(rTimer);rTimer=0;rq=[];
  conns.clear();relayG.clear();others.clear();role=null;code=null;via=null;me='local';fire()}
 const newPeer=id=>new Promise((ok,no)=>{const o={debug:0,config:ICE};const p=id?new Peer(id,o):new Peer(o);let done=0;
  p.on('open',x=>{done=1;ok(p)});p.on('error',e=>{if(!done){done=1;try{p.destroy()}catch(_){}no(e)}});setTimeout(()=>{if(!done){done=1;try{p.destroy()}catch(_){}no(new Error('timeout'))}},12000)});
 const mkCode=()=>Array.from({length:5},()=>AB[Math.floor(Math.random()*AB.length)]).join('');
 async function host(want){want=/^[A-HJKMNP-Z2-9]{5}$/.test(want||'')?want:'';if(role==='host'&&code)return code;reset();
  let ok=false;try{await load(PJS,'Peer');ok=true}catch(e){}
  if(ok)for(let i=0;i<4;i++){const c=i===0&&want||mkCode();
   try{peer=await newPeer(PFX+c)}catch(e){peer=null;if(e&&e.type==='unavailable-id')continue;break}
   code=c;me=peer.id;break}
  if(!code){code=want||mkCode();me=rid()} // ต่อเซิร์ฟเวอร์ PeerJS ไม่ได้ ใช้ทางสำรองอย่างเดียว
  role='host';
  if(peer){peer.on('connection',c=>{c.on('open',()=>{conns.set(c.peer,c);try{c.send({t:'p',peer:me,pres});for(const o of others.values())c.send({t:'p',peer:o.peer,pres:o.presence})}catch(e){}});
    c.on('data',m=>onHostMsg(c.peer,m));const g=()=>gone(c.peer);c.on('close',g);c.on('error',g)});
   peer.on('disconnected',()=>{try{peer&&peer.reconnect()}catch(e){}})}
  try{await relayOn()}catch(e){if(!peer){reset();throw new Error('เชื่อมต่อเซิร์ฟเวอร์ไม่ได้ ตรวจอินเทอร์เน็ตแล้วลองใหม่')}}
  fire();return code}
 function joinDirect(c){return new Promise((ok,no)=>{let done=0;const fin=e=>{if(done)return;done=1;e?no(e):ok()};
  peer.on('error',e=>fin(Object.assign(new Error(e&&e.type==='peer-unavailable'?'ไม่พบห้อง '+c+' (หัวหน้าห้องอาจปิดเกมไปแล้ว)':'direct'),{gone:!!(e&&e.type==='peer-unavailable')})));
  hc=peer.connect(PFX+c,{serialization:'json',reliable:true});
  hc.on('open',()=>{if(done)return;via='direct';try{hc.send({t:'p',pres})}catch(e){}fin()});hc.on('data',m=>{if(via==='direct')onGuestMsg(m)});
  hc.on('close',()=>{if(via==='direct'){others.clear();fire()}});setTimeout(()=>fin(new Error('direct')),8000)})}
 async function joinRelay(c){via='relay';await relayOn();
  // ทักหัวหน้าห้องแล้วรอสถานะตอบกลับ
  for(let i=0;i<32;i++){if(i%4===0)rsend({t:'p',pres});if([...others.values()].some(o=>o.presence&&o.presence.co&&o.presence.co.r==='h'))return;await new Promise(r=>setTimeout(r,250))}
  throw new Error('ไม่พบห้อง '+c+' (หัวหน้าห้องอาจปิดเกมไปแล้ว หรือยังไม่ได้เริ่มเกม)')}
 async function join(raw){const c=String(raw||'').toUpperCase().replace(/[^A-Z0-9]/g,'').slice(0,5);if(c.length!==5)throw new Error('รหัสห้องมี 5 ตัว');
  reset();role='guest';code=c;
  try{await load(PJS,'Peer');peer=await newPeer();me=peer.id}catch(e){peer=null;me=rid()}
  if(peer&&!T.forceRelay){try{await joinDirect(c);return c}catch(e){if(e.gone){reset();throw e}}
   try{hc&&hc.close()}catch(e){}hc=null;try{peer.destroy()}catch(e){}peer=null}
  try{await joinRelay(c)}catch(e){reset();throw new Error(e&&e.message&&e.message.startsWith('ไม่พบ')?e.message:'เชื่อมต่อห้อง '+c+' ไม่สำเร็จ ตรวจอินเทอร์เน็ตแล้วลองใหม่')}
  return c}
 const room={
  presence:async patch=>{pres=Object.assign({},pres);for(const k in patch){if(patch[k]===null)delete pres[k];else pres[k]=patch[k]}
   if(role==='host')toGuests({t:'p',peer:me,pres});else if(role==='guest')toHost({t:'p',pres})},
  emit:async(topic,data)=>{if(role==='host')toGuests({t:'e',topic,data,peer:me});else if(role==='guest')toHost({t:'e',topic,data})},
  on:(topic,h)=>{(ls[topic]=ls[topic]||[]).push(h);return()=>{ls[topic]=(ls[topic]||[]).filter(x=>x!==h)}},
  onPeers:h=>{hs.push(h);setTimeout(fire,0);return()=>{hs=hs.filter(x=>x!==h)}},
  peers:()=>snap(),connected:()=>true};
 setInterval(sweep,2000);
 window.P2P={host,join,close:reset,get code(){return code},get role(){return role},get via(){return via},_test:T};
 window.claude=window.claude||{};window.claude.use=async n=>n==='room'?room:null;
 addEventListener('pagehide',()=>{try{reset()}catch(e){}});
})();
