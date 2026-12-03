"""Pure product attribute extraction and eBay taxonomy mapping rules."""
import re
from seller_validation import normalize_aspects

ALIASES={'Brand':'brand_name brand','Model':'model_name model_number item_model_number model','Unit Quantity':'unit_count','Unit Type':'unit_count_type','Item Weight':'item_weight product_weight','Features':'other_special_features_of_the_product special_feature special_features features','Location':'target_use_body_part body_part','Main Purpose':'benefits product_benefits','Material':'material_type material','MPN':'manufacturer_part_number part_number mpn','Type':'product_type item_form','Suitable For':'recommended_uses_for_product suitable_for','Colour':'colour color','Number of Items':'number_of_items','Size':'size size_name','Country of Origin':'country_of_origin','Number in Pack':'number_in_pack number_of_pieces'}
ALIASES.update({'Formulation':'item_form formulation','Skin Type':'skin_type','Main Purpose':'benefits product_benefits','Body Area':'target_use_body_part use_for body_part recommended_uses_for_product','Location':'target_use_body_part use_for body_part','Scent':'scent_name scent','Volume':'item_volume volume','Size':'size size_name package_size_name','Features':'other_special_features_of_the_product special_feature special_features features material_features material_type_free','Type':'item_type_name product_type item_form','Manufacturer':'manufacturer','UPC':'upc','EAN':'ean','Ingredients':'ingredients'})
# Map only attributes describing the item itself; never infer parcel dimensions.
ALIASES.update({
    'Item Weight':'item_weight product_weight',
    'Weight':'item_weight product_weight weight',
    'Item Dimensions':'item_dimensions item_dimensions_l_x_w_x_h product_dimensions product_dimensions_l_x_w_x_h dimensions',
    'Dimensions':'item_dimensions item_dimensions_l_x_w_x_h product_dimensions product_dimensions_l_x_w_x_h dimensions',
    'Item Length':'item_length product_length length',
    'Item Width':'item_width product_width width',
    'Item Height':'item_height product_height height',
    'Item Depth':'item_depth product_depth depth',
    'Length':'item_length product_length length',
    'Width':'item_width product_width width',
    'Height':'item_height product_height height',
    'Depth':'item_depth product_depth depth',
    'Model Number':'model_number item_model_number model_name model',
    'Manufacturer Part Number':'manufacturer_part_number part_number mpn',
    'Age Range':'age_range_description age_range',
    'Age Level':'manufacturer_recommended_age recommended_age age_range_description',
    'Recommended Age Range':'manufacturer_recommended_age recommended_age age_range_description',
    'Material':'material_type material',
    'Theme':'theme',
    'Set Name':'set_name',
    'Included Components':'included_components',
    'Educational Objective':'educational_objective',
    'Manufacturer Warranty':'manufacturer_warranty_description manufacturer_warranty',
    'Unit Count':'unit_count',
    'Number of Packs':'number_of_packs',
})
def norm(s): return re.sub(r'[^a-z0-9]+','_',str(s).lower()).strip('_')
def attributes(p):
    a={}
    def walk(d):
        for k,v in d.items():
            if isinstance(v,dict): walk(v)
            elif isinstance(v,(str,int,float)) and str(v).strip(): a[norm(k)]=str(v).strip()
            elif isinstance(v,list) and all(isinstance(x,str) for x in v): a[norm(k)]=', '.join(v)
    for k in ('overview','details','identifiers','specifications','measurements','item_details','features_and_specs','additional_details','product_information'):
        if isinstance(p.get(k),dict): walk(p[k])
    if isinstance(p.get('brand'),dict) and p['brand'].get('name'): a['brand']=p['brand']['name']
    for k,v in p.items():
        if v is not None and (k.startswith('Spec: ') or norm(k) in ('item_weight','unit_count','number_of_items','size')): a[norm(k.removeprefix('Spec: '))]=str(v)
    # The source may explicitly identify axis order. Generic "Item Dimensions"
    # is not enough to determine the individual length, width and height.
    for key in ('item_dimensions_l_x_w_x_h','product_dimensions_l_x_w_x_h','item_dimensions_l_w_h','product_dimensions_l_w_h'):
        m=re.fullmatch(r'(\d+(?:\.\d+)?)\s*[x×]\s*(\d+(?:\.\d+)?)\s*[x×]\s*(\d+(?:\.\d+)?)\s*(mm|cm|m|millimetres?|millimeters?|centimetres?|centimeters?|metres?|meters?|inches?|in|ft|feet)',a.get(key,''),re.I)
        if m:
            for axis,val in zip(('length','width','height'),m.groups()[:3]):
                a.setdefault('item_'+axis,val+' '+m[4])
            break
    return a
def mapping(p,schema):
    a=attributes(p); out={}; missing=[]; review=[]; adjustments=[]
    for asp in schema.get('aspects',[]):
        n=asp['localizedAspectName']; con=asp.get('aspectConstraint',{}); keys=[norm(n)]+ALIASES.get(n,'').split(); v=next((a[k] for k in keys if a.get(k)), '')
        conflicts=p.get('specification_conflicts') or {}
        conflicting=next((k for k in keys if k in conflicts),None)
        if not conflicting and norm(n) in ('item_length','length','item_width','width','item_height','height'):
            conflicting=next((k for k in ('item_dimensions_l_x_w_x_h','product_dimensions_l_x_w_x_h','item_dimensions_l_w_h','product_dimensions_l_w_h') if k in conflicts),None)
        if conflicting:
            review.append({'field':n,'value':' | '.join(conflicts[conflicting]),'reason':'Conflicting source specifications; verify actual item'})
            if con.get('aspectRequired'): missing.append(n)
            continue
        if n in ('Colour','Color') and re.fullmatch(r'\d+\s*(?:pcs?|pieces?|pack|count|units?)',v,re.I):
            review.append({'field':n,'value':v,'reason':'Pack quantity is not a verified colour'})
            if con.get('aspectRequired'): missing.append(n)
            continue
        if n=='Main Purpose' and re.fullmatch(r'[a-z]+(?:_[a-z]+)+',v): v=v.replace('_',' ').title()
        if n=='Volume': v=re.sub(r'(?i)millilit(?:re|er)s?', 'ml',v)
        if n=='Features' and con.get('itemToAspectCardinality')=='MULTI':
            v='|'.join(dict.fromkeys(a[k] for k in [norm(n)]+ALIASES[n].split() if a.get(k)))
        if n in ('Unit Quantity','Unit Type'):
            m=re.fullmatch(r'(\d+(?:\.\d+)?)\s*(.*)',a.get('unit_count',''))
            if m:
                if n=='Unit Quantity': v=m[1].removesuffix('.0')
                elif m[2].lower() in ('count','pieces','unit','units'): v='Unit'
                elif m[2].lower() in ('ml','millilitre','millilitres','milliliter','milliliters'): v='ml'
                elif m[2].lower() in ('g','gram','grams'): v='g'
        allowed={norm(x['localizedValue']):x['localizedValue'] for x in asp.get('aspectValues',[])}
        if v and con.get('aspectMode')=='SELECTION_ONLY':
            parts=[v] if norm(v) in allowed or con.get('itemToAspectCardinality')!='MULTI' else re.split(r'[,;|]',v)
            if all(norm(x) in allowed for x in parts): v='|'.join(allowed[norm(x)] for x in parts)
            else: review.append({'field':n,'value':v,'reason':'Not a permitted selection'}); v=''
        if v:
            try:
                cleaned=normalize_aspects({'aspects':{n:[v]}},{'aspects':[asp]},adjustments)['aspects'].get(n,[])
                v='|'.join(cleaned)
            except ValueError as exc:
                review.append({'field':n,'value':v,'reason':'Too long' if 'exceeds' in str(exc) else str(exc)}); v=''
        if v: out['C:'+n]=v
        elif con.get('aspectRequired'): missing.append(n)
    return {'mapped':out,'missing_required':missing,'review':review,'source_attributes':a,'aspect_adjustments':adjustments}
