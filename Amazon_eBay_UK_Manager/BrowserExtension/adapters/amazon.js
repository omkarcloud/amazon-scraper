/* Amazon UK to eBay draft capture, v3.1. Run on a product page in DevTools.
 * Reads the current page only. No external API, no image downloads, no eval.
 * Clicks ONLY product gallery image tiles if embedded data is incomplete.
 * Set clickFallback:false to disable gallery interaction.
 * Node exports at the bottom are for offline tests, not browser use.
 */
(async function () {
  'use strict';
  const DEBUG='[AmazonToEbay v3.1]';
  const config={markup:5,defaultStock:3,clickFallback:false};
  const log=(...args)=>console.log(DEBUG,...args);
  const clean=v=>String(v??'').replace(/[\u200e\u200f\u202a-\u202e]/g,'').replace(/\s+/g,' ').trim();
  // Safely read JavaScript object/array literals, including nested arrays and
  // single quoted keys, without executing Amazon's inline JavaScript.
  function literalEnd(s,i){
    const start=s[i]; let quote='',escaped=false; const stack=[];
    if(start==='"'||start==="'")quote=start;
    else if(start==='{'||start==='[')stack.push(start);
    else {while(i<s.length&&!/[,}\]]/.test(s[i]))i++;return i;}
    for(let j=i+1;j<s.length;j++){
      const c=s[j];
      if(quote){if(escaped)escaped=false;else if(c==='\\')escaped=true;else if(c===quote){quote='';if(!stack.length)return j+1;}continue;}
      if(c==='"'||c==="'"){quote=c;continue;}
      if(c==='{'||c==='[')stack.push(c);
      else if(c==='}'||c===']'){if(stack.pop()!==(c==='}'?'{':'['))return -1;if(!stack.length)return j+1;}
    }return -1;
  }
  function decodeString(s){
    if(s[0]==='"'){try{return JSON.parse(s);}catch{}}
    if(!['"',"'"].includes(s[0]))return s.trim();
    return s.slice(1,-1).replace(/\\(?:u([0-9a-f]{4})|x([0-9a-f]{2})|([\\/'"bfnrt]))/gi,(_,u,x,c)=>u||x?String.fromCharCode(parseInt(u||x,16)):({b:'\b',f:'\f',n:'\n',r:'\r',t:'\t'}[c]??c));
  }
  function members(s){
    const out=[]; const arr=s[0]==='[';let i=1;
    const skip=()=>{while(i<s.length&&/[\s,]/.test(s[i]))i++;};
    while(i<s.length){skip();if(s[i]==='}'||s[i]===']')break;let key=String(out.length);
      if(!arr){let end;if(['"',"'"].includes(s[i])){end=literalEnd(s,i);if(end<0)break;key=decodeString(s.slice(i,end));i=end;}else{const m=s.slice(i).match(/^[\w$]+/);if(!m)break;key=m[0];i+=key.length;}while(/\s/.test(s[i]||''))i++;if(s[i++]!==':')break;}
      while(/\s/.test(s[i]||''))i++;const end=literalEnd(s,i);if(end<=i)break;out.push([key,s.slice(i,end).trim()]);i=end;
    }return out;
  }
  function normalise(raw){
    try{if(typeof raw!=='string')return '';const u=new URL(raw.replace(/\\\//g,'/').trim());
      if(u.protocol!=='https:'||u.username||u.password||u.port||!/(^|\.)(media-amazon\.com|ssl-images-amazon\.com|images-amazon\.com)$/i.test(u.hostname))return '';
      const at=u.pathname.lastIndexOf('/images/I/');if(at<0)return '';
      const p=u.pathname.slice(at);if(!/\.(jpe?g|png|webp)$/i.test(p)||/play[-_]?icon|video|overlay/i.test(p))return '';
      return u.origin+p;
    }catch{return '';}
  }
  function id(raw){return normalise(raw).split('/').pop().split('._')[0].replace(/\.(jpe?g|png|webp)$/i,'');}
  function size(raw){const m=raw.match(/_(?:SL|SX|SY|UL|UX|UY|US|SS|SR)(\d+)/ig)||[];return Math.max(0,...m.map(x=>Number(x.match(/\d+/)[0])));}
  function usable(raw){const u=normalise(raw);return u&&size(u)>=500?u:'';}
  function entriesFrom(s){return members(s).filter(([,v])=>v[0]==='{').map(([,v])=>{
    const fields=Object.fromEntries(members(v));const get=k=>decodeString(fields[k]||'');
    const opts=[get('hiRes'),get('large')];
    if(fields.main?.startsWith('{'))opts.push(...members(fields.main).map(([key])=>key));
    const best=opts.map(usable).filter(Boolean).sort((a,b)=>size(b)-size(a))[0]||'';
    return {best,thumb:get('thumb'),hiRes:get('hiRes'),large:get('large')};
  }).filter(x=>x.best);}
  function galleries(scripts){const out=[];
    for(const [index,text] of scripts.entries()){
      for(const m of text.matchAll(/(?:["']colorImages["']|\bcolorImages)\s*:\s*\{/g)){
        const start=m.index+m[0].lastIndexOf('{'),end=literalEnd(text,start);if(end<0)continue;
        for(const [key,value] of members(text.slice(start,end))){if(value[0]!=='[')continue;const entries=entriesFrom(value);if(entries.length)out.push({key,index,entries});}
      }
    }return out;
  }
  function selectGallery(candidates,mainId,thumbIds){
    thumbIds=[...new Set(thumbIds)];
    const ranked=candidates.map(g=>{const ids=new Set(g.entries.flatMap(e=>[id(e.best),id(e.thumb),id(e.large),id(e.hiRes)].filter(Boolean)));return {...g,score:(mainId&&ids.has(mainId)?100:0)+thumbIds.filter(x=>ids.has(x)).length};}).sort((a,b)=>b.score-a.score);
    if(!ranked.length||!ranked[0].score)return null;
    // When the displayed main is known, require that asset or at least two matching thumbnails.
    if(mainId&&ranked[0].score<100&&ranked[0].score<2)return null;
    // Equal score is safe only if the candidate URLs are the same.
    const signature=g=>g.entries.map(e=>id(e.best)).join('|');
    if(ranked[1]?.score===ranked[0].score&&signature(ranked[1])!==signature(ranked[0]))return null;
    return ranked[0];
  }
  const TEMPLATE="#INFO,Version=0.0.2,Template= eBay-draft-listings-template_GB,,,,,,,,\r\n#INFO Action and Category ID are required fields. 1) Set Action to Draft 2) Please find the category ID for your listings here: https://pages.ebay.com/sellerinformation/news/categorychanges.html,,,,,,,,,,\r\n\"#INFO After you've successfully uploaded your draft from the Seller Hub Reports tab, complete your drafts to active listings here: https://www.ebay.co.uk/sh/lst/drafts\",,,,,,,,,,\r\n#INFO,,,,,,,,,,\r\nAction(SiteID=UK|Country=GB|Currency=GBP|Version=1193|CC=UTF-8),Custom label (SKU),Category ID,Title,UPC,Price,Quantity,Item photo URL,Condition ID,Description,Format\r\n";

  // Only listing-relevant attributes. Missing values are empty, not guesses.
  const aliases={
    'Type':['Insole Type','Product Type','Item Form'], 'Brand':['Brand Name'],
    'Body Area':['Target Use Body Part','Use for'], 'Main Purpose':['Recommended Uses For Product','Product Benefits','Benefits'],
    'Department':['Target Gender'], 'Size':['Size Name'], 'Material':['Material Type'],
    'MPN':['Manufacturer Part Number','Part Number'], 'Labels & Certifications':['Certification','Certifications'],
    'Colour':['Color'], 'Features':['Other Special Features of the Product','Special Features','Special Feature'],
    'Country of Origin':[], 'Theme':[], 'Item Height':[], 'Item Length':[], 'Item Width':[],
    'Model':['Item Model Number','Model Number','Model Name'], 'Unit Quantity':['Unit Count'], 'Unit Type':[],
    'EAN':['European Article Number'], 'UPC':['Universal Product Code'], 'GTIN':[], 'Manufacturer':[],
    'Product Dimensions':['Item Dimensions','Item Dimensions L x W x H'], 'Item Weight':['Weight'],
    'Package Dimensions':[], 'Package Weight':[], 'Number of Items':['Item Package Quantity'],
    'Arch Type':[], 'Insert Foot Shape Compatibility':[], 'Corrective Support':[], 'Item Form':[],
    'Style':[], 'Pattern':[], 'Shape':[], 'Capacity':[], 'Compatibility':['Compatible Devices'],
    'Age Range':['Age Range Description'], 'Power Source':[], 'Voltage':[], 'Wattage':[],
    'Batteries Required':[], 'Included Components':['Package Contents'], 'Warranty':['Manufacturer Warranty']
  };
  function relevantSpecs(raw){const out={};for(const [key,names] of Object.entries(aliases)){const match=[key,...names].map(k=>Object.keys(raw).find(x=>x.toLowerCase()===k.toLowerCase())).find(k=>k&&clean(raw[k]));out[key]=match?clean(raw[match]):'';}return out;}
  function validGTIN(v){const s=clean(v);if(!/^\d{8}$|^\d{12}$|^\d{13}$|^\d{14}$/.test(s))return false;let sum=0;for(let i=s.length-2,w=3;i>=0;i--,w=4-w)sum+=Number(s[i])*w;return (10-sum%10)%10===Number(s.at(-1));}
  const html=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  function listingDescription(p){const parts=[];if(p.description)parts.push('<p>'+html(p.description)+'</p>');if(p.feature_bullets.length)parts.push('<h3>About this item</h3><ul>'+p.feature_bullets.map(v=>'<li>'+html(v)+'</li>').join('')+'</ul>');const entries=Object.entries(p.item_specifics).filter(([k,v])=>v&&!/^(GTIN|UPC|EAN)$/.test(k));if(entries.length)parts.push('<h3>Product details</h3><ul>'+entries.map(([k,v])=>'<li>'+html(k)+': '+html(v)+'</li>').join('')+'</ul>');return parts.join('');}
  function csvCell(v){let x=String(v??'').replace(/\r\n|\r|\n/g,'\r\n');if(/^[\s\u0000-\u001f]*[=+\-@]/.test(x))x="'"+x;return /[,"\r\n]/.test(x)?'"'+x.replace(/"/g,'""')+'"':x;}
  function imageField(urls){const out=[];for(const raw of urls){const u=usable(raw);if(!u||out.some(v=>id(v)===id(u)))continue;if(out.length>=12)break;if([...out,u].join('|').length<=2048)out.push(u);}return out.join('|');}
  function draftCSV(p,category,condition='NEW'){category=clean(category);if(!/^[1-9]\d{0,11}$/.test(category))throw Error('CATEGORY_REQUIRED: enter a verified eBay category ID');if(p.variant_conflict)throw Error('ASIN_CONFLICT: open the exact variant and recapture');if(!['NEW','USED'].includes(condition))throw Error('CONDITION_INVALID: enter NEW or USED');const upc=[p.item_specifics.UPC,p.item_specifics.GTIN].find(v=>/^\d{12}$/.test(v)&&validGTIN(v))||'';const row=['Draft',p.asin,category,Array.from(p.title).slice(0,80).join(''),upc,p.ebay_price??'',p.ebay_quantity,imageField([p.main_image.link,...p.images.map(x=>x.link)]),condition,listingDescription(p),'FixedPrice'];if(row.length!==11)throw Error('CSV_COLUMN_COUNT');return TEMPLATE+row.map(csvCell).join(',')+'\r\n';}
  if(typeof module!=='undefined'&&module.exports){module.exports={literalEnd,members,normalise,id,size,usable,galleries,selectGallery,relevantSpecs,validGTIN,draftCSV,imageField};return;}
  const q=(s,r=document)=>r.querySelector(s),qa=(s,r=document)=>[...r.querySelectorAll(s)];
  const text=e=>clean(e?.innerText)||clean(e?.textContent);
  const first=(...ss)=>ss.map(s=>text(q(s))).find(Boolean)||'';
  if(location.protocol!=='https:'||!/(^|\.)amazon\.co\.uk$/i.test(location.hostname)||q('#captchacharacters,form[action*="validateCaptcha"]'))throw Error('Open a normal Amazon UK product page.');
  const asin=()=>clean(q('#ASIN')?.value||q('input[name="ASIN"]')?.value||location.pathname.match(/\/(?:dp|gp\/product|gp\/aw\/d)\/([A-Z0-9]{10})/i)?.[1]).toUpperCase();
  const initialAsin=asin(),title=first('#productTitle','#title span','#ebooksProductTitle');
  if(!title||!/^[A-Z0-9]{10}$/.test(initialAsin))throw Error('Product title or selected ASIN missing.');
  const warnings=[],specs=Object.create(null);const warn=m=>{warnings.push(m);console.warn(DEBUG,m);};
  const put=(k,v)=>{k=clean(k).replace(/[:：]+$/,'').trim();v=clean(v);if(k&&v&&k!==v&&k.length<150&&v.length<10000&&!Object.keys(specs).some(x=>x.toLowerCase()===k.toLowerCase()))specs[k]=v;};
  const roots=['#productOverview_feature_div','#productDetails','#productDetails_feature_div','#productDetails_techSpec_section_1','#productDetails_techSpec_section_2','#productDetails_detailBullets_sections1','#productDetails_db_sections','#productFactsDesktopExpander','#productFactsDesktop_feature_div','#productDetailsExpander','#productDetails_expanderTables_depthLeftSections','#productDetails_expanderTables_depthRightSections','#technicalSpecifications','#technicalSpecifications_section_1','#productFactsDesktop_feature_div','#detailBullets_feature_div'];
  const within=s=>roots.map(r=>r+' '+s).join(',');
  for(const row of qa(within('tr')+','+within('[role="row"]'))){const cells=qa('th,td,[role="rowheader"],[role="cell"]',row);if(cells.length>=2)put(text(cells[0]),text(cells[1]));}
  for(const row of qa('#detailBullets_feature_div li,#detailBulletsWrapper_feature_div li')){const key=q('.a-text-bold',row);if(key)put(text(key),clean(row.textContent).replace(clean(key.textContent),'').replace(/^\s*[:：]\s*/,''));}
  for(const dt of qa(within('dt')))if(dt.nextElementSibling?.tagName==='DD')put(text(dt),text(dt.nextElementSibling));
  for(const row of qa(within('.a-fixed-left-grid')+','+within('.a-row')+','+within('[class*="specification-row"]')+','+within('li'))){const k=q('.a-col-left,.a-text-bold,.a-color-secondary,[class*="label"]',row),v=q('.a-col-right,.a-color-base,[class*="value"]',row);if(k&&v&&k!==v&&!k.contains(v)&&!v.contains(k))put(text(k),text(v));}
  const spec=(...keys)=>{for(const key of keys){const match=Object.keys(specs).find(x=>x.toLowerCase()===key.toLowerCase());if(match)return specs[match];}return '';};
  const variations={};for(const el of qa('[id^="variation_"]')){const v=text(q('.selection',el));if(v)variations[el.id.replace(/^variation_/,'').replace(/_name$/,'')]=v;}
  const bullets=[...new Set(qa('#feature-bullets li .a-list-item,#feature-bullets li,#featureBullets_feature_div li,#aboutThisItem_feature_div li').map(text).filter(x=>x&&!/^(see more|show more|about this item|report an issue|ask alexa)[.!]?$/i.test(x)))];
  const description=first('#productDescription','#productDescription_feature_div','#productDescriptionExpander','#bookDescription_feature_div');
  // Keep long descriptions separate from bullet points and do not use review/FAQ sections.
  const brand=spec('Brand','Brand Name')||first('#bylineInfo').replace(/^Visit the\s+|^Brand:\s*/i,'').replace(/\s+Store$/i,'');
  let price=null,priceSource='';for(const s of ['#corePriceDisplay_desktop_feature_div .priceToPay .a-offscreen','#corePrice_feature_div .priceToPay .a-offscreen','#apex_desktop .priceToPay .a-offscreen','#corePrice_feature_div .a-price:not(.a-text-price) .a-offscreen','#priceblock_ourprice','#priceblock_dealprice','#price_inside_buybox','#newBuyBoxPrice']){const v=clean(q(s)?.textContent);if(/^£?\s*\d[\d,]*(?:\.\d{1,2})?$/.test(v)&&Number(v.replace(/[£,\s]/g,''))>0){price=Number(v.replace(/[£,\s]/g,''));priceSource=s;break;}}
  if(price===null)warn('PRICE_MISSING');
  const availability=first('#availability','#availabilityInsideBuyBox_feature_div','#outOfStock');const limited=availability.match(/(?:only|just)\s+(\d+)\s+(?:(?:items?|units?)\s+)?left/i);const basket=q('#add-to-cart-button');const available=!!(basket&&!basket.disabled&&basket.getAttribute('aria-disabled')!=='true'&&basket.getClientRects().length);
  const stock=/currently unavailable|out of stock|not available|not in stock/i.test(availability)?'Out of stock':limited?'Limited stock':/in stock|available to ship/i.test(availability)?'In stock':available&&price!==null?'Available to order':'Unknown';
  const quantity=price===null?0:stock==='Limited stock'?Math.min(config.defaultStock,Number(limited[1])):['In stock','Available to order'].includes(stock)?config.defaultStock:0;
  const main=()=>q('#landingImage')||q('#imgTagWrapperId img')||q('#main-image img');
  const bestDOM=(el,exclude='')=>{if(!el)return '';const opts=[el.getAttribute('data-old-hires'),el.getAttribute('data-hires'),el.currentSrc,el.src];try{opts.push(...Object.keys(JSON.parse(el.getAttribute('data-a-dynamic-image')||'{}')));}catch{}return opts.map(usable).filter(u=>u&&id(u)!==exclude).sort((a,b)=>size(b)-size(a))[0]||'';};
  const tiles=()=>qa('#altImages li,#imageBlockThumbs li,#imageBlockThumbs_feature_div li').filter(tile=>{const im=q('img',tile);return im&&!/video|play[-_ ]?icon|360|spin|view more/i.test([im.src,im.alt,tile.className,tile.id,tile.getAttribute('aria-label')].join(' '))&&!q('.videoThumbnail,.a-icon-play,[data-action*="video"]',tile);});
  const mainURL=bestDOM(main());const thumbIds=tiles().map(t=>id(q('img',t)?.src)).filter(Boolean);
  const candidates=galleries([...document.scripts].map(s=>s.textContent||''));const selected=selectGallery(candidates,id(mainURL),thumbIds);
  log('Gallery diagnostics',{scripts:document.scripts.length,candidates:candidates.length,selected:selected?.key||null,thumbs:thumbIds.length,main:mainURL});
  const found=new Map();function add(u,source){u=usable(u);if(u&&(!found.has(id(u))||size(u)>size(found.get(id(u)).url)))found.set(id(u),{url:u,source});}
  // Preserve gallery order. The first image is the main image if metadata is matched.
  if(selected)for(const entry of selected.entries)add(entry.best,'embedded gallery');
  else add(mainURL,'main DOM');
  // Fallback: click only gallery tiles on the same page. Read the actual new
  // main image after it changes, never upscale a thumbnail by guessing its URL.
  const sleep=ms=>new Promise(r=>setTimeout(r,ms));
  if(config.clickFallback&&tiles().length>found.size){
    log('Gallery fallback: reading each visible image tile');const original=tiles().find(t=>t.matches('.selected,.a-button-selected')||q('.a-button-selected,[aria-selected="true"]',t))||tiles()[0];
    for(const [i,tile] of tiles().entries()){
      if(asin()!==initialAsin){warn('VARIANT_CHANGED: stopped gallery clicks');break;}
      const before=id(bestDOM(main()));const target=q('img',tile)||tile;
      target.dispatchEvent(new MouseEvent('mouseover',{bubbles:true}));target.click();
      let next='';for(let j=0;j<12;j++){await sleep(150);next=bestDOM(main(),before);if(next&&id(next)!==before)break;}
      if(asin()!==initialAsin){warn('VARIANT_CHANGED: stopped gallery clicks');break;}
      if(next&&id(next)!==before){add(next,'gallery tile '+(i+1));log('Tile',i+1,next);}else log('Tile',i+1,'no new high resolution image (may already be selected)');
    }
    if(asin()===initialAsin&&original){const target=q('img',original)||original;target.click();}
  }
  if(asin()!==initialAsin)throw Error('Variant changed during capture; retry on the exact variant.');
  const detailsAsin=spec('ASIN');const variantConflict=/^[A-Z0-9]{10}$/.test(detailsAsin)&&detailsAsin!==initialAsin;if(variantConflict)warn('ASIN_CONFLICT: check the selected variant');
  const imageURLs=[...found.values()].map(x=>x.url);const mainImage=selected?.entries[0]?.best||mainURL||imageURLs[0]||'';
  const galleryURLs=imageURLs.filter(u=>id(u)!==id(mainImage));if(!galleryURLs.length)warn('GALLERY_INCOMPLETE: no additional high resolution images found');
  if(!bullets.length)warn('ABOUT_MISSING');if(!description)warn('DESCRIPTION_MISSING');
  const itemSpecifics=relevantSpecs(specs);
  itemSpecifics.Brand=brand; itemSpecifics.Colour=variations.color||variations.colour||itemSpecifics.Colour; itemSpecifics.Size=variations.size||itemSpecifics.Size;
  if(!itemSpecifics.UPC&&/^\d{12}$/.test(itemSpecifics.GTIN)&&validGTIN(itemSpecifics.GTIN))itemSpecifics.UPC=itemSpecifics.GTIN;
  if(!itemSpecifics.EAN&&/^\d{13}$/.test(itemSpecifics.GTIN)&&validGTIN(itemSpecifics.GTIN))itemSpecifics.EAN=itemSpecifics.GTIN;
  if(!mainImage)warn('MAIN_IMAGE_MISSING');if(thumbIds.length>imageURLs.length)warn('GALLERY_INCOMPLETE: fewer large images than gallery tiles');
  const result={asin:initialAsin,amazon_url:'https://www.amazon.co.uk/dp/'+initialAsin,title,ebay_title:Array.from(title).slice(0,80).join(''),brand,amazon_price:price??'',ebay_price:price===null?'':((Math.round(price*100)+Math.round(config.markup*100))/100).toFixed(2),amazon_availability:availability,ebay_quantity:quantity,category_id:'',condition:'NEW',feature_bullets:bullets,description,item_specifics:itemSpecifics,main_image:{link:mainImage},images:galleryURLs.map(link=>({link})),images_count:galleryURLs.length,images_flat:galleryURLs.join(','),all_images_ebay:imageField([mainImage,...galleryURLs]),variant_conflict:variantConflict,warnings};
  if(variantConflict)throw Error('Selected ASIN conflicts with product details. Open the exact variant.');
  const pathId=location.pathname.match(/\/(?:dp|gp\/product|gp\/aw\/d)\/([A-Z0-9]{10})(?:[/?]|$)/i)?.[1]?.toUpperCase();
  if(pathId!==initialAsin)throw Error('Selected ASIN differs from the page URL. Open the exact variant.');
  const norm=k=>clean(k).toLowerCase().replace(/[^a-z0-9]+/g,'_').replace(/^_|_$/g,'');
  const details=Object.fromEntries(Object.entries(specs).filter(([k])=>!['asin','best_sellers_rank','customer_reviews','feedback'].includes(norm(k))).map(([k,v])=>[norm(k),v]));
  if(variations.color||variations.colour)details.colour=variations.color||variations.colour;
  if(variations.size)details.size=variations.size;
  const identifiers={};
  for(const k of ['UPC','EAN','GTIN'])if(validGTIN(itemSpecifics[k]))identifiers[k.toLowerCase()]=itemSpecifics[k];
  if(itemSpecifics.MPN)identifiers.part_number=itemSpecifics.MPN;
  if(itemSpecifics.Model)identifiers.model_number=itemSpecifics.Model;
  const gbp=priceSource&&/^£/.test(clean(q(priceSource)?.textContent));
  return {asin:initialAsin,link:result.amazon_url,title,brand:brand?{name:brand}:null,
          price:{currency:gbp?'GBP':null,amount:gbp?price:null},availability:{text:availability,is_in_stock:stock==='Out of stock'?false:['Limited stock','In stock','Available to order'].includes(stock)?true:null,quantity_left:limited?Number(limited[1]):null},
          details,identifiers,bullets,description,images:[...new Set([mainImage,...galleryURLs].filter(Boolean))].map(link=>({link})),warnings,extracted_at:new Date().toISOString()};
})();
