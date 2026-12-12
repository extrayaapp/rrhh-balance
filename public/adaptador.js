/* Conector de la app con Supabase: login, base de datos, usuarios y descargas. */
{
const CFG=window.CFG||{};
const SB=window.supabase.createClient(CFG.url,CFG.key,{auth:{persistSession:true,autoRefreshToken:true}});
window.__sb=SB;
let SES=null,PERFIL=null,resolver;const listo=new Promise(r=>resolver=r);
/* ---- áreas: cada dato de estas colecciones pertenece a un área ---- */
const AREA_COLS=new Set(['personal','cuadrillas','ausencias','novedades','cierres','ingresos','areacfg']);
const PREF_COLS=new Set(['cierres','ingresos','areacfg']);   // su id se guarda como "area__id"
let AREA=null;const TODAS='*';
const conArea=col=>AREA_COLS.has(col)&&AREA&&AREA!==TODAS;
const idDb=(col,id)=>PREF_COLS.has(col)&&!String(id).includes('__')?(AREA&&AREA!==TODAS?AREA:'x')+'__'+id:id;
const idApp=(col,id)=>PREF_COLS.has(col)&&AREA!==TODAS?String(id).replace(/^[^_]*__/,''):id;
/* 'partes' es una vista: junta las novedades de cada persona y día */
const NUMK=['extra','extraEspecial','nocturna','extraNocturna','especial','feriadoTrabajado','difHoras','retiro','tardeMin'];
function juntar(lista){const g={};for(const n of [...lista].sort((a,b)=>String(a.creado).localeCompare(String(b.creado)))){
    const k=n.fecha+'_'+n.cuadrillaId,p=(g[k]??={fecha:n.fecha,cuadrillaId:n.cuadrillaId,area:n.area,items:{}}),it=(p.items[n.personaId]??={});
    for(const[c,v]of Object.entries(n)){if(['fecha','cuadrillaId','personaId','area','por','porNombre','creado'].includes(c)||v==null||v==='')continue;
      if(NUMK.includes(c))it[c]=(+it[c]||0)+(+v||0);else if(['motivo','obs','nota'].includes(c))it[c]=[it[c],v].filter(Boolean).join(' · ');else it[c]=v}}
  return Object.entries(g).map(([id,d])=>snap(id,d))}
const err=e=>({code:e?.code==='42501'?'invalid_argument':'unavailable',message:e?.message||String(e)});
const snap=(id,d)=>({id,exists:d!=null,data:()=>d??undefined,metadata:{fromCache:false,hasPendingWrites:false}});
const qsnap=rows=>({docs:rows,size:rows.length,empty:!rows.length,docChanges:()=>[],metadata:{fromCache:false,hasPendingWrites:false}});
const isObj=v=>v&&typeof v==='object'&&!Array.isArray(v);
const merge=(a,b)=>{const o={...a};for(const[k,v]of Object.entries(b))o[k]=isObj(v)&&isObj(o[k])?merge(o[k],v):v;return o};

/* tiempo real: un canal, cada escucha se refresca cuando cambia su colección */
const escuchas=new Set();let canal=null,tmr={};
function avisar(col){for(const l of escuchas)if(!col||l.col===col||(col==='novedades'&&l.col==='partes')||(col==='__perfiles'&&(l.col==='usuarios'||l.col==='solicitudes')))l.refrescar()}
function tiempoReal(){if(canal)return;canal=SB.channel('rrhh')
  .on('postgres_changes',{event:'*',schema:'public',table:'app_docs'},p=>{const c=p.new?.col||p.old?.col;clearTimeout(tmr[c]);tmr[c]=setTimeout(()=>avisar(c),150)})
  .on('postgres_changes',{event:'*',schema:'public',table:'perfiles'},()=>{clearTimeout(tmr.p);tmr.p=setTimeout(()=>avisar('__perfiles'),150)})
  .subscribe()}
setInterval(()=>avisar(null),60000);

const OPS={'==':'eq','>=':'gte','<=':'lte','>':'gt','<':'lt','!=':'neq'};
async function leer(col,filtros){
  if(col==='usuarios'||col==='solicitudes'){
    let q=SB.from('perfiles').select('user_id,rol,cuadrilla_id,creado,areas,permisos');q=col==='usuarios'?q.not('rol','is',null):q.is('rol',null);
    const{data,error}=await q;if(error)throw err(error);
    return data.map(r=>snap(r.user_id,col==='usuarios'?{rol:r.rol,cuadrillaId:r.cuadrilla_id,areas:r.areas,permisos:r.permisos}:{pedido:r.creado}))}
  if(col==='partes')return juntar((await leer('novedades',filtros)).map(s=>s.data()));
  if(col==='personal'){const{data,error}=await SB.rpc('leer_personal',{p_area:conArea(col)?AREA:null});if(error)throw err(error);return data.map(r=>snap(r.id,r.data))}
  let q=SB.from('app_docs').select('id,data').eq('col',col);if(conArea(col))q=q.eq('data->>area',AREA);
  for(const[f,op,v]of filtros){const m=OPS[op];if(!m)throw{code:'invalid_argument',message:'Operador '+op};q=q[m]('data->>'+f,v)}
  const{data,error}=await q;if(error)throw err(error);return data.map(r=>snap(idApp(col,r.id),r.data))}
async function leerDoc(col,id){
  if(col==='usuarios'||col==='solicitudes'){const{data,error}=await SB.from('perfiles').select('rol,cuadrilla_id,creado').eq('user_id',id).maybeSingle();if(error)throw err(error);
    if(col==='usuarios')return snap(id,data?.rol?{rol:data.rol,cuadrillaId:data.cuadrilla_id}:null);return snap(id,data&&!data.rol?{pedido:data.creado}:null)}
  const{data,error}=await SB.from('app_docs').select('data').eq('col',col).eq('id',idDb(col,id)).maybeSingle();if(error)throw err(error);return snap(id,data?.data??null)}
async function escribir(col,id,d){
  if(col==='solicitudes')return;
  if(col==='usuarios'){const{error}=await SB.from('perfiles').update({rol:d.rol??null,cuadrilla_id:d.cuadrillaId??null}).eq('user_id',id);if(error)throw err(error);avisar('__perfiles');return}
  if(AREA_COLS.has(col)&&!d.area){if(!AREA||AREA===TODAS)throw{code:'invalid_argument',message:'Elegí un área arriba para guardar'};d={...d,area:AREA}}
  const{error}=await SB.from('app_docs').upsert({col,id:idDb(col,id),data:d});if(error)throw err(error);avisar(col)}
async function borrar(col,id){
  if(col==='usuarios'){const{error}=await SB.from('perfiles').update({rol:null,cuadrilla_id:null}).eq('user_id',id);if(error)throw err(error);avisar('__perfiles');return}
  const{error}=await SB.from('app_docs').delete().eq('col',col).eq('id',idDb(col,id));if(error)throw err(error);avisar(col)}

function consulta(col,filtros=[]){
  const self={
    where:(f,op,v)=>consulta(col,[...filtros,[f,op,v]]),orderBy:()=>self,limit:()=>self,
    get:async()=>qsnap(await leer(col,filtros)),
    onSnapshot(next,error){const l={col,refrescar:()=>leer(col,filtros).then(r=>next(qsnap(r)),e=>error?.(e))};escuchas.add(l);tiempoReal();l.refrescar();return()=>escuchas.delete(l)},
    doc:id=>documento(col,id||(crypto.randomUUID?crypto.randomUUID():Date.now().toString(36)+Math.random().toString(36).slice(2))),
    add:async d=>{const r=self.doc();await r.set(d);return r},path:col};
  return self}
function documento(col,id){
  return{id,path:col+'/'+id,
    get:()=>leerDoc(col,id),
    set:d=>escribir(col,id,d),
    update:async d=>{if(col==='usuarios')return escribir(col,id,d);const s=await leerDoc(col,id);if(!s.exists)throw{code:'invalid_argument',message:'No existe'};return escribir(col,id,merge(s.data(),d))},
    delete:()=>borrar(col,id),
    onSnapshot(next,error){const l={col,refrescar:()=>leerDoc(col,id).then(next,e=>error?.(e))};escuchas.add(l);tiempoReal();l.refrescar();return()=>escuchas.delete(l)},
    collection:()=>{throw new TypeError('Subcolecciones no soportadas')}}}
const DB={doc:p=>{const[c,i]=p.split('/');return documento(c,i)},collection:c=>consulta(c)};

window.__cambiarArea=a=>{try{localStorage.setItem('rrhh_area',a)}catch{}location.reload()};
const ADM=()=>['admin','superadmin'].includes(PERFIL?.rol);
const USER={
  isOwner:async()=>ADM(),canEdit:async()=>ADM(),can:async()=>null,
  id:async()=>SES?.user?.id??null,
  me:async()=>({id:SES?.user?.id??null,name:PERFIL?.nombre||SES?.user?.email||'',email:SES?.user?.email??null,avatarUrl:'',color:'#7fa38d',isOwner:ADM(),canEdit:ADM()}),
  async profiles(ids){ids=[...new Set([].concat(ids))];const out={};for(const i of ids)out[i]={id:i,name:'',email:null,avatarUrl:'',color:'#7fa38d',isMe:i===SES?.user?.id,guest:false,roles:null};
    if(ids.length){const{data}=await SB.from('perfiles').select('user_id,nombre,email').in('user_id',ids);for(const r of data||[])out[r.user_id].name=r.nombre||r.email||'';}return out},
  async search(q){let r=SB.from('perfiles').select('user_id,nombre,email').limit(8);if(q)r=r.or(`nombre.ilike.%${q.replace(/[%,()]/g,'')}%,email.ilike.%${q.replace(/[%,()]/g,'')}%`);
    const{data}=await r;return(data||[]).map(x=>({id:x.user_id,name:x.nombre||x.email,email:x.email,avatarUrl:'',color:'#7fa38d',isMe:x.user_id===SES?.user?.id,guest:false,roles:null}))}};

const DESCARGAS={save:async({filename,data})=>{const b=data instanceof Blob?data:new Blob([data]);const u=URL.createObjectURL(b),a=document.createElement('a');a.href=u;a.download=filename;document.body.appendChild(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(u),4000);return{status:'saved'}}};

window.claude={use:async n=>{await listo;return n==='db'?DB:n==='user'?USER:n==='downloads'?DESCARGAS:null}};

/* ---------- login ---------- */
const $l=s=>document.querySelector(s);
function modo(m){$l('#lg').dataset.m=m;$l('#lgtit').textContent={entrar:'Entrar',crear:'Crear cuenta',olvido:'Recuperar contraseña',nueva:'Nueva contraseña'}[m];
  $l('#lgnom').hidden=m!=='crear';$l('#lgpass').hidden=m==='olvido';$l('#lgmail').hidden=m==='nueva';
  $l('#lgbtn').textContent={entrar:'Entrar',crear:'Crear cuenta',olvido:'Enviar mail',nueva:'Guardar contraseña'}[m];$l('#lgmsg').textContent=''}
async function entrar(s){SES=s;const{data}=await SB.from('perfiles').select('*').eq('user_id',s.user.id).maybeSingle();PERFIL=data;window.__PERFIL=data;
  /* área activa: la guardada si el usuario la tiene; si no, la primera de las suyas */
  const sup=data?.rol==='superadmin';let mis=data?.areas||[];
  if(sup){const r=await SB.from('app_docs').select('id,data').eq('col','areas');mis=(r.data||[]).filter(x=>x.data?.activa!==false).sort((a,b)=>(a.data.orden??99)-(b.data.orden??99)).map(x=>x.id)}
  window.__MIS_AREAS=mis;let a=null;try{a=localStorage.getItem('rrhh_area')}catch{}
  AREA=(a===TODAS&&sup)||mis.includes(a)?a:(mis[0]||null);window.__AREA=AREA;
  $l('#lg').hidden=true;$l('#salir').hidden=false;$l('#quien').textContent=PERFIL?.nombre||s.user.email;arrancarLatido();resolver()}
/* ---------- presencia: en línea, ingresos y salidas ---------- */
const DISP=(()=>{const u=navigator.userAgent||'';if(/iPad/.test(u)||(/Macintosh/.test(u)&&navigator.maxTouchPoints>1))return'iPad';if(/iPhone/.test(u))return'iPhone';if(/Android/.test(u))return/Mobile/.test(u)?'Celular Android':'Tablet Android';if(/Windows/.test(u))return'PC Windows';if(/Macintosh/.test(u))return'Mac';return'Otro'})();
let latT=null;const latido=()=>{if(SES&&document.visibilityState==='visible')SB.rpc('latido',{p_disp:DISP}).then(()=>{},()=>{})};
function arrancarLatido(){latido();clearInterval(latT);latT=setInterval(latido,60000)}
document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible')latido()});
document.addEventListener('DOMContentLoaded',async()=>{
  modo('entrar');
  $l('#lgform').addEventListener('submit',async e=>{e.preventDefault();const m=$l('#lg').dataset.m,mail=$l('#lgmail input').value.trim(),pw=$l('#lgpass input').value,msg=$l('#lgmsg');msg.textContent='…';
    try{let r;
      if(m==='entrar'){r=await SB.auth.signInWithPassword({email:mail,password:pw});if(r.error)throw r.error;await entrar(r.data.session)}
      else if(m==='crear'){if(pw.length<8)throw{message:'La contraseña tiene que tener al menos 8 caracteres'};r=await SB.auth.signUp({email:mail,password:pw,options:{data:{nombre:$l('#lgnom input').value.trim()}}});if(r.error)throw r.error;
        if(r.data.session)await entrar(r.data.session);else msg.textContent='Te mandamos un mail para confirmar la cuenta. Confirmala y después entrá.'}
      else if(m==='olvido'){r=await SB.auth.resetPasswordForEmail(mail,{redirectTo:location.origin+location.pathname});if(r.error)throw r.error;msg.textContent='Listo: revisá tu correo.'}
      else if(m==='nueva'){r=await SB.auth.updateUser({password:pw});if(r.error)throw r.error;const s=(await SB.auth.getSession()).data.session;if(s)await entrar(s)}
    }catch(x){msg.textContent=({'Invalid login credentials':'Mail o contraseña incorrectos','User already registered':'Ese mail ya tiene cuenta: entrá'})[x.message]||x.message||'Error'}});
  $l('#lgcrear').addEventListener('click',()=>modo('crear'));$l('#lgolv').addEventListener('click',()=>modo('olvido'));$l('#lgvolver').addEventListener('click',()=>modo('entrar'));
  $l('#salir').addEventListener('click',async()=>{try{await SB.rpc('salir')}catch{}await SB.auth.signOut();location.reload()});
  SB.auth.onAuthStateChange((ev,s)=>{if(ev==='PASSWORD_RECOVERY'){$l('#lg').hidden=false;modo('nueva')}});
  const{data}=await SB.auth.getSession();if(data.session&&!location.hash.includes('type=recovery'))await entrar(data.session);
});
}
