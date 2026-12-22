/* ตัวเชื่อมเล่นด้วยกันสำหรับเวอร์ชันเว็บ (GitHub Pages)
   ใช้ PeerJS ต่อเครื่องผู้เล่นถึงกันตรงๆ หัวหน้าห้องได้รหัสห้อง 5 ตัว เพื่อนพิมพ์รหัสเพื่อเข้าร่วม
   ทำหน้าที่แทน claude.use('room') ด้วยคำสั่งชุดเดียวกัน: presence, emit, on, onPeers
   หัวหน้าห้องเป็นศูนย์กลาง ข้อมูลจากเพื่อนแต่ละคนผ่านหัวหน้าห้องไปถึงคนอื่น */
(()=>{
 const PJS='https://cdn.jsdelivr.net/npm/peerjs@1.5.4/dist/peerjs.min.js',PFX='thanrod-v1-',AB='ABCDEFGHJKMNPQRSTUVWXYZ23456789';
 let peer=null,me='local',code=null,role=null,hc=null,pres={},hs=[],ls={};
 const conns=new Map(),others=new Map();
 const loadLib=()=>window.Peer?Promise.resolve():new Promise((ok,no)=>{const s=document.createElement('script');s.src=PJS;s.onload=ok;s.onerror=()=>no(new Error('โหลดตัวเชื่อมต่อไม่ได้ ตรวจอินเทอร์เน็ตแล้วลองใหม่'));document.head.appendChild(s)});
 const snap=()=>[{peer:me,isMe:true,sameTab:true,kind:'viewer',presence:pres,updatedAt:Date.now()},...others.values()];
 const fire=()=>{const p=snap();for(const h of hs)try{h({peers:p,joined:[],left:[],updated:[]})}catch(e){}};
 const deliver=(topic,data,from)=>{for(const h of ls[topic]||[])try{h({topic,data,peer:from,isMe:false,sameTab:false,kind:'viewer'})}catch(e){}};
 const setOther=(id,p)=>{others.set(id,{peer:id,isMe:false,sameTab:false,kind:'viewer',presence:p||{},updatedAt:Date.now()});fire()};
 const drop=id=>{if(others.delete(id))fire()};
 const toGuests=(m,skip)=>{for(const[id,c]of conns)if(id!==skip&&c.open)try{c.send(m)}catch(e){}};
 function onHostMsg(c,m){if(!m||typeof m!=='object')return;const id=c.peer;
  if(m.t==='p'){setOther(id,m.pres);toGuests({t:'p',peer:id,pres:m.pres},id)}
  else if(m.t==='e'&&typeof m.topic==='string'){deliver(m.topic,m.data,id);toGuests({t:'e',topic:m.topic,data:m.data,peer:id},id)}}
 function onGuestMsg(m){if(!m||typeof m!=='object')return;
  if(m.t==='p'&&m.peer!==me)setOther(m.peer,m.pres);else if(m.t==='e'&&typeof m.topic==='string')deliver(m.topic,m.data,m.peer);else if(m.t==='bye')drop(m.peer)}
 function reset(){try{peer&&peer.destroy()}catch(e){}peer=null;hc=null;conns.clear();others.clear();role=null;code=null;me='local';fire()}
 const newPeer=id=>new Promise((ok,no)=>{const p=id?new Peer(id,{debug:0}):new Peer({debug:0});let done=0;
  p.on('open',x=>{done=1;ok(p)});p.on('error',e=>{if(!done){done=1;try{p.destroy()}catch(_){}no(e)}});setTimeout(()=>{if(!done){done=1;try{p.destroy()}catch(_){}no(new Error('timeout'))}},15000)});
 async function host(){if(role==='host'&&code)return code;reset();await loadLib();
  for(let i=0;i<4;i++){const c=Array.from({length:5},()=>AB[Math.floor(Math.random()*AB.length)]).join('');
   try{peer=await newPeer(PFX+c)}catch(e){if(e&&e.type==='unavailable-id')continue;throw new Error('เชื่อมต่อเซิร์ฟเวอร์ไม่ได้ ตรวจอินเทอร์เน็ตแล้วลองใหม่')}
   code=c;role='host';me=peer.id;
   peer.on('connection',c=>{c.on('open',()=>{conns.set(c.peer,c);try{c.send({t:'p',peer:me,pres});for(const o of others.values())c.send({t:'p',peer:o.peer,pres:o.presence})}catch(e){}});
    c.on('data',m=>onHostMsg(c,m));const gone=()=>{conns.delete(c.peer);drop(c.peer);toGuests({t:'bye',peer:c.peer})};c.on('close',gone);c.on('error',gone)});
   peer.on('disconnected',()=>{try{peer.reconnect()}catch(e){}});fire();return code}
  throw new Error('สร้างรหัสห้องไม่ได้ ลองใหม่อีกครั้ง')}
 async function join(raw){const c=String(raw||'').toUpperCase().replace(/[^A-Z0-9]/g,'').slice(0,5);if(c.length!==5)throw new Error('รหัสห้องมี 5 ตัว');
  reset();await loadLib();try{peer=await newPeer()}catch(e){throw new Error('เชื่อมต่อเซิร์ฟเวอร์ไม่ได้ ตรวจอินเทอร์เน็ตแล้วลองใหม่')}me=peer.id;role='guest';
  await new Promise((ok,no)=>{let done=0;const fin=e=>{if(done)return;done=1;if(e){reset();no(e)}else ok()};
   peer.on('error',e=>fin(new Error(e&&e.type==='peer-unavailable'?'ไม่พบห้อง '+c+' (หัวหน้าห้องอาจปิดเกมไปแล้ว)':'เชื่อมต่อห้องไม่ได้')));
   hc=peer.connect(PFX+c,{serialization:'json',reliable:true});
   hc.on('open',()=>{code=c;try{hc.send({t:'p',pres})}catch(e){}fin()});hc.on('data',onGuestMsg);
   hc.on('close',()=>{others.clear();fire()});setTimeout(()=>fin(new Error('เชื่อมต่อห้อง '+c+' ไม่สำเร็จ เครือข่ายอาจบล็อกการเชื่อมต่อตรง')),15000)})
  return c}
 const room={
  presence:async patch=>{pres=Object.assign({},pres);for(const k in patch){if(patch[k]===null)delete pres[k];else pres[k]=patch[k]}
   if(role==='host')toGuests({t:'p',peer:me,pres});else if(role==='guest'&&hc&&hc.open)try{hc.send({t:'p',pres})}catch(e){}},
  emit:async(topic,data)=>{if(role==='host')toGuests({t:'e',topic,data,peer:me});else if(role==='guest'&&hc&&hc.open)try{hc.send({t:'e',topic,data})}catch(e){}},
  on:(topic,h)=>{(ls[topic]=ls[topic]||[]).push(h);return()=>{ls[topic]=(ls[topic]||[]).filter(x=>x!==h)}},
  onPeers:h=>{hs.push(h);setTimeout(fire,0);return()=>{hs=hs.filter(x=>x!==h)}},
  peers:()=>snap(),connected:()=>true};
 window.P2P={host,join,close:reset,get code(){return code},get role(){return role}};
 window.claude=window.claude||{};window.claude.use=async n=>n==='room'?room:null;
 addEventListener('pagehide',()=>{try{peer&&peer.destroy()}catch(e){}});
})();
