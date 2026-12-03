'use strict';
const statusBox=document.getElementById('status'),extract=document.getElementById('extract'),openManager=document.getElementById('open');
let processing=false;
function state(message){statusBox.textContent=message}
async function active(){const [tab]=await chrome.tabs.query({active:true,currentWindow:true});return {tab,match:SupplierCore.identify(tab?.url)}}
active().then(({match})=>{if(match)document.getElementById('platform').textContent=match.adapter.label+' · '+match.id}).catch(()=>{});
openManager.onclick=async()=>{try{await SupplierTransport.focus(await SupplierTransport.managerTab())}catch(e){state(e.message)}};
extract.onclick=async()=>{
 if(processing)return;processing=true;extract.disabled=openManager.disabled=true;state('Reading the current product…');
 try{
  const {tab,match}=await active();
  if(!match||!Number.isInteger(tab?.id))throw Error('Open a supported Amazon UK or Temu product page.');
  const out=await chrome.scripting.executeScript({target:{tabId:tab.id},world:match.adapter.world,files:[match.adapter.file]});
  const message=SupplierCore.envelope(match,out[0]?.result);
  state('Sending product to your local manager…');
  const manager=await SupplierTransport.managerTab();
  await SupplierTransport.deliver(manager,message);
  state('Received by manager. Review and import.');
  try{await SupplierTransport.focus(manager)}catch{state('Received by manager. Open the manager tab to review.')}
 }catch(e){state('Extraction not completed: '+(e?.message||'Unable to read page'))}
 finally{processing=false;extract.disabled=openManager.disabled=false}
};
