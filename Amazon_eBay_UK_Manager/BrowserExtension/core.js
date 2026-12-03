'use strict';
const SupplierCore=(()=>{
 const VERSION=1,MAX=10*1024*1024;
 const adapters=[
  {id:'amazon',label:'Amazon UK',file:'adapters/amazon.js',world:'ISOLATED',
   identify:u=>/(^|\.)amazon\.co\.uk$/i.test(u.hostname)?u.pathname.match(/\/(?:dp|gp\/product|gp\/aw\/d)\/([A-Z0-9]{10})(?:[/?]|$)/i)?.[1]?.toUpperCase():null,
   productId:p=>p.asin,link:p=>p.link,currency:p=>p.price?.currency},
  {id:'temu',label:'Temu UK',file:'adapters/temu.js',world:'MAIN',
   identify:u=>{if(!/(^|\.)temu\.com$/i.test(u.hostname))return null;const ids=u.searchParams.getAll('goods_id'),slug=u.pathname.match(/-g-(\d+)\.html$/i)?.[1];if(ids.length>1||(slug&&ids.length&&slug!==ids[0]))return null;const id=slug||ids[0];return /^\d{1,20}$/.test(id||'')?id:null},
   productId:p=>p.product_id,link:p=>p.product_url,currency:p=>p.currency}
 ];
 function identify(value){
  try{const u=new URL(value);if(u.protocol!=='https:'||u.username||u.password||u.port)return null;
   for(const adapter of adapters){const id=adapter.identify(u);if(id)return {adapter,id}}
  }catch{}return null
 }
 function envelope(match,p){
  if(!match||!p||typeof p!=='object'||Array.isArray(p)||typeof p.title!=='string'||!p.title.trim()||match.adapter.productId(p)!==match.id)throw Error('Product identity or title not verified.');
  const target=identify(match.adapter.link(p));
  if(!target||target.adapter.id!==match.adapter.id||target.id!==match.id)throw Error('Product URL does not match captured product.');
  const c=match.adapter.currency(p);
  if(c!=='GBP'&&!(match.adapter.id==='amazon'&&c==null&&p.price?.amount==null))throw Error('Use the UK storefront with GBP pricing.');
  const result={version:VERSION,platform:match.adapter.id,product:p};
  if(JSON.stringify(result).length>MAX)throw Error('Product capture exceeds 10 MB.');
  return result
 }
 function managerUrl(value){try{const u=new URL(value);return ['http://127.0.0.1:8001','http://localhost:8001'].includes(u.origin)&&u.pathname==='/manager'&&!u.username&&!u.password}catch{return false}}
 return {VERSION,adapters,identify,envelope,managerUrl};
})();
if(typeof module!=='undefined'&&module.exports)module.exports=SupplierCore;
