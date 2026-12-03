'use strict';
// Stage only in the exact loopback manager, never send credentials or auto-retry delivery.
const SupplierTransport=(()=>{
 const MANAGER='http://127.0.0.1:8001/manager';
 async function managerTab(){
  const tabs=await chrome.tabs.query({url:['http://127.0.0.1/*','http://localhost/*']});
  return tabs.find(t=>SupplierCore.managerUrl(t.url))||await chrome.tabs.create({url:MANAGER,active:false})
 }
 async function deliver(tab,message){
  for(let i=0;i<20;i++){
   const current=await chrome.tabs.get(tab.id);
   if(current.url&&current.url!=='about:blank'&&!SupplierCore.managerUrl(current.url))throw Error('Start the local manager using your BAT launcher.');
   let ready=false;
   if(SupplierCore.managerUrl(current.url)){
    try{const r=await chrome.scripting.executeScript({target:{tabId:tab.id},world:'MAIN',func:()=>typeof window.managerReceiveSupplierCapture==='function'});ready=r[0]?.result===true}catch{}
   }
   if(ready){
    const result=await chrome.scripting.executeScript({target:{tabId:tab.id},world:'MAIN',args:[message],func:m=>{
     if(!['http://127.0.0.1:8001','http://localhost:8001'].includes(location.origin)||location.pathname!=='/manager')return {ok:false,error:'Wrong dashboard'};
     return window.managerReceiveSupplierCapture(m);
    }});
    const ack=result[0]?.result;
    if(ack?.ok!==true)throw Error(ack?.error||'Transfer not acknowledged. Review the manager before retrying.');
    return
   }
   await new Promise(resolve=>setTimeout(resolve,400))
  }
  throw Error('Local manager not ready. Start the BAT launcher and retry.')
 }
 async function focus(tab){await chrome.tabs.update(tab.id,{active:true});await chrome.windows.update(tab.windowId,{focused:true})}
 return {managerTab,deliver,focus}
})();
