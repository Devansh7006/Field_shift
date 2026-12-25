import {
  Agent2PredictionOutput,
  BackendPriority,
  RankedRotationStrategy,
  ZoneRotationsResponse,
} from '../api/fieldshiftApi';
import { FarmerLang } from './farmerTranslations';

const CITY_HI: Record<string, string> = {
  Aligarh: 'अलीगढ़',
  Amroha: 'अमरोहा',
  Baghpat: 'बागपत',
  Bijnor: 'बिजनौर',
  Bulandshahr: 'बुलंदशहर',
  Meerut: 'मेरठ',
  Moradabad: 'मुरादाबाद',
  Muzaffarnagar: 'मुजफ्फरनगर',
  Rampur: 'रामपुर',
  Saharanpur: 'सहारनपुर',
  Shamli: 'शामली',
};

const CROP_TOKENS_HI: [RegExp, string][] = [
  [/Sugarcane/gi, 'गन्ना'],
  [/Basmati Rice/gi, 'बासमती धान'],
  [/Paddy/gi, 'धान'],
  [/Rice/gi, 'धान'],
  [/Wheat/gi, 'गेहूँ'],
  [/Potato/gi, 'आलू'],
  [/Mustard/gi, 'सरसों'],
  [/Barley/gi, 'जौ'],
  [/Maize/gi, 'मक्का'],
  [/Bajra/gi, 'बाजरा'],
  [/Pulses/gi, 'दलहन'],
  [/Mentha/gi, 'मेंथा'],
  [/Fodder/gi, 'चारा'],
  [/Vegetables/gi, 'सब्ज़ियाँ'],
  [/Melons/gi, 'खरबूजा-तरबूज'],
  [/Mango/gi, 'आम'],
  [/Agroforestry/gi, 'कृषि-वानिकी'],
  [/Orchards/gi, 'बागवानी'],
  [/Monoculture/gi, 'एकल फसल'],
  [/Cane/gi, 'गन्ना'],
];

const SOIL_TEXTURE_HI: Record<string, string> = {
  'Alluvial Loam': 'जलोढ़ दोमट मिट्टी',
  'Alluvial Silt': 'जलोढ़ गाद मिट्टी',
  'Clayey Alluvium': 'चिकनी जलोढ़ मिट्टी',
  'Clayey Loam': 'चिकनी दोमट मिट्टी',
  'Clayey Silt': 'चिकनी गाद मिट्टी',
  'Coarse Loam': 'मोटी दोमट मिट्टी',
  'Deep Alluvial': 'गहरी जलोढ़ मिट्टी',
  'Deep Alluvium': 'गहरी जलोढ़ मिट्टी',
  'Deep Loam': 'गहरी दोमट मिट्टी',
  'Deep Silt': 'गहरी गाद मिट्टी',
  'Deep Silt Loam': 'गहरी गाद दोमट मिट्टी',
  'Fertile Loam': 'उपजाऊ दोमट मिट्टी',
  'Ganga Basin Loam': 'गंगा क्षेत्र दोमट मिट्टी',
  'Gravelly Loam': 'कंकरीली दोमट मिट्टी',
  'River Alluvium': 'नदी जलोढ़ मिट्टी',
  'Sandy Loam': 'बलुई दोमट मिट्टी',
  'Silt Loam': 'गाद दोमट मिट्टी',
};

const AREA_PHRASES_HI: [RegExp, string][] = [
  [/Sugar Basin Central/gi, 'चीनी क्षेत्र मध्य'],
  [/Sugar Basin/gi, 'चीनी क्षेत्र'],
  [/Sugar Belt/gi, 'गन्ना पट्टी'],
  [/Agro Belt/gi, 'कृषि पट्टी'],
  [/Ganga Basin/gi, 'गंगा क्षेत्र'],
  [/Tube Well/gi, 'ट्यूबवेल'],
  [/North-West/gi, 'उत्तर-पश्चिम'],
  [/North-East/gi, 'उत्तर-पूर्व'],
  [/South-West/gi, 'दक्षिण-पश्चिम'],
  [/South-East/gi, 'दक्षिण-पूर्व'],
];

const AREA_WORD_HI: Record<string, string> = {
  afzalgarh: 'अफजलगढ़',
  agarwal: 'अग्रवाल',
  agri: 'कृषि',
  agricultural: 'कृषि',
  agriculture: 'कृषि',
  agro: 'कृषि',
  agroforestry: 'कृषि-वानिकी',
  ahar: 'अहार',
  ailum: 'एलम',
  akrabad: 'अकराबाद',
  aligarh: 'अलीगढ़',
  alluvium: 'जलोढ़ क्षेत्र',
  aminagar: 'अमीनगर',
  amroha: 'अमरोहा',
  anupshahr: 'अनूपशहर',
  arnia: 'अरनिया',
  asifabad: 'आसिफाबाद',
  atrauli: 'अतरौली',
  aurangabad: 'औरंगाबाद',
  azam: 'आज़म',
  babri: 'बाबरी',
  bachhraon: 'बछरायूं',
  badgaon: 'बड़गांव',
  badhla: 'बढला',
  baghpat: 'बागपत',
  baghra: 'बघरा',
  bahadur: 'बहादुर',
  bahsuma: 'बहसूमा',
  banat: 'बनत',
  baraut: 'बड़ौत',
  barhapur: 'बढ़ापुर',
  barla: 'बरला',
  barley: 'जौ',
  basin: 'क्षेत्र',
  basmati: 'बासमती',
  bawli: 'बावली',
  behat: 'बेहट',
  belt: 'पट्टी',
  beswan: 'बेसवां',
  bhagatpur: 'भगतपुर',
  bhawan: 'भवन',
  bhawanpur: 'भावनपुर',
  bhojpur: 'भोजपुर',
  bhokarhedi: 'भोकरहेड़ी',
  bhoorbaral: 'भूरबराल',
  bhopa: 'भोपा',
  bidauli: 'बिडौली',
  bijauli: 'बिजौली',
  bijnor: 'बिजनौर',
  bilari: 'बिलारी',
  bilaspur: 'बिलासपुर',
  binauli: 'बिनौली',
  block: 'ब्लॉक',
  border: 'सीमा',
  budhana: 'बुढ़ाना',
  bugrasi: 'बुगरासी',
  bujurg: 'बुजुर्ग',
  bulandshahr: 'बुलंदशहर',
  canal: 'नहर',
  cane: 'गन्ना',
  central: 'मध्य',
  chamraua: 'चमरौआ',
  chandaus: 'चंडौस',
  chandpur: 'चांदपुर',
  charthawal: 'चरथावल',
  chausana: 'चौसाना',
  chhaprauli: 'छपरौली',
  chhatari: 'छतारी',
  chhutmalpur: 'छुटमलपुर',
  chilkana: 'चिलकाना',
  chuchela: 'चुचेला',
  cluster: 'क्लस्टर',
  corridor: 'पट्टी',
  crop: 'फसल',
  dabathwa: 'दबथवा',
  dandiyal: 'दंडियाल',
  danpur: 'दानपुर',
  daranagar: 'दारानगर',
  daurala: 'दौराला',
  debai: 'डिबाई',
  deepa: 'दीपा',
  deoband: 'देवबंद',
  dhamora: 'धमोरा',
  dhampur: 'धामपुर',
  dhanaura: 'धनौरा',
  dhanipur: 'धनीपुर',
  dharampur: 'धरमपुर',
  dilari: 'डिलारी',
  dingarpur: 'डिंगरपुर',
  doghat: 'दोघट',
  dudhli: 'दूधली',
  east: 'पूर्व',
  farm: 'खेत',
  farming: 'खेती',
  farmland: 'कृषि भूमि',
  farmlands: 'कृषि भूमि',
  farms: 'खेत',
  fatehpur: 'फतेहपुर',
  fields: 'खेत',
  firojpur: 'फिरोजपुर',
  floodplain: 'कछार क्षेत्र',
  foothill: 'तलहटी',
  foothills: 'तलहटी',
  gabhana: 'गभाना',
  gagalheri: 'गागलहेड़ी',
  gagol: 'गगोल',
  gajraula: 'गजरौला',
  ganga: 'गंगा',
  gangeshwari: 'गंगेश्वरी',
  gangiri: 'गंगीरी',
  gangoh: 'गंगोह',
  garhi: 'गढ़ी',
  goharni: 'गोहरनी',
  gonda: 'गोंडा',
  grain: 'अनाज',
  gulaothi: 'गुलावठी',
  haldaur: 'हल्दौर',
  hapur: 'हापुड़',
  harduaganj: 'हरदुआगंज',
  hasanpur: 'हसनपुर',
  hastinapur: 'हस्तिनापुर',
  heartland: 'मुख्य क्षेत्र',
  heempur: 'हीमपुर',
  iglas: 'इगलास',
  imma: 'इम्मा',
  incholi: 'इंचौली',
  intensive: 'सघन',
  irrigated: 'सिंचित',
  jahangirabad: 'जहांगीराबाद',
  jalalabad: 'जलालाबाद',
  jalilpur: 'जलीलपुर',
  janikhurd: 'जानीखुर्द',
  jansath: 'जानसठ',
  jawan: 'जवां',
  jhinjhana: 'झिंझाना',
  joya: 'जोया',
  ka: 'का',
  kailsa: 'कैलसा',
  kairana: 'कैराना',
  kakore: 'ककोड़',
  kakrauli: 'ककरौली',
  kalan: 'कलां',
  kaland: 'कलंद',
  kalinadi: 'काली नदी',
  kalyanpur: 'कल्याणपुर',
  kandhla: 'कांधला',
  kanth: 'कांठ',
  karnawal: 'करनावल',
  katha: 'कथा',
  kazamabad: 'काज़माबाद',
  kemri: 'केमरी',
  khadar: 'खादर',
  khair: 'खैर',
  kharkhoda: 'खरखौदा',
  khatauli: 'खतौली',
  khekra: 'खेकड़ा',
  khera: 'खेड़ा',
  khurd: 'खुर्द',
  khurja: 'खुर्जा',
  kiratpur: 'किरतपुर',
  kitholi: 'किठोली',
  kithore: 'किठौर',
  koil: 'कोइल',
  kotana: 'कोटाना',
  kotwali: 'कोतवाली',
  kudana: 'कुड़ाना',
  kundarki: 'कुंदरकी',
  lakhaoti: 'लखावटी',
  lawar: 'लावड़',
  lodha: 'लोधा',
  loni: 'लोनी',
  machhra: 'मछरा',
  mandawar: 'मंडावर',
  mandi: 'मंडी',
  mango: 'आम',
  maniharan: 'मनिहारन',
  maswasi: 'मसवासी',
  mawana: 'मवाना',
  meerut: 'मेरठ',
  mentha: 'मेंथा',
  milak: 'मिलक',
  miranpur: 'मीरापुर',
  modinagar: 'मोदीनगर',
  mohiuddinpur: 'मोहिउद्दीनपुर',
  moradabad: 'मुरादाबाद',
  morna: 'मोरना',
  mundali: 'मुंडाली',
  mundha: 'मुंडा',
  mustard: 'सरसों',
  muzaffarabad: 'मुजफ्फराबाद',
  muzaffarnagar: 'मुजफ्फरनगर',
  nagal: 'नागल',
  nagar: 'नगर',
  nagina: 'नगीना',
  najibabad: 'नजीबाबाद',
  nakur: 'नकुड़',
  nanauta: 'नानौता',
  nangli: 'नंगली',
  naugawan: 'नौगांवा',
  nehtaur: 'नहटौर',
  niloha: 'निलोहा',
  noorpur: 'नूरपुर',
  north: 'उत्तर',
  orchards: 'बागवानी',
  paddy: 'धान',
  pahasu: 'पहासू',
  pakbara: 'पाकबड़ा',
  panchli: 'पांचली',
  pande: 'पांडे',
  parikshitgarh: 'परीक्षितगढ़',
  partapur: 'परतापुर',
  perimeter: 'बाहरी क्षेत्र',
  phalawda: 'फलौदा',
  pilana: 'पिलाना',
  plain: 'मैदान',
  plains: 'मैदान',
  pohalli: 'पोहल्ली',
  potato: 'आलू',
  pukhta: 'पुख्ता',
  purkazi: 'पुरकाज़ी',
  puwarka: 'पुवारका',
  qadeem: 'कदीम',
  raja: 'राजा',
  rajpura: 'राजपुरा',
  ramganga: 'रामगंगा',
  rampur: 'रामपुर',
  rasoolpur: 'रसूलपुर',
  rathora: 'राठौरा',
  raza: 'रज़ा',
  rehra: 'रेहरा',
  rice: 'धान',
  riverbed: 'नदी तलहटी',
  riverine: 'नदी तट',
  rohana: 'रोहाना',
  rohta: 'रोहटा',
  rural: 'ग्रामीण',
  rustamnagar: 'रुस्तमनगर',
  sadar: 'सदर',
  sadat: 'सादात',
  sadhauli: 'साढौली',
  sahanpur: 'सहनपुर',
  saharanpur: 'सहारनपुर',
  sahaspur: 'सहसपुर',
  saidnagar: 'सैदनगर',
  saidpur: 'सैदपुर',
  saifni: 'सैफनी',
  saifpur: 'सैफपुर',
  sakoti: 'सकोटी',
  sambhal: 'संभल',
  sankrod: 'सांकरोद',
  sarai: 'सराय',
  sardhana: 'सरधना',
  sarsawa: 'सरसावा',
  sarurpur: 'सरूरपुर',
  sasni: 'सासनी',
  sector: 'खंड',
  seohara: 'स्योहारा',
  sewalkhas: 'सिवालखास',
  shahabad: 'शाहाबाद',
  shahjahanpur: 'शाहजहांपुर',
  shahpur: 'शाहपुर',
  shamli: 'शामली',
  sherkot: 'शेरकोट',
  shikarpur: 'शिकारपुर',
  siana: 'स्याना',
  sikandarpur: 'सिकंदरपुर',
  sikandrabad: 'सिकंदराबाद',
  sisauli: 'सिसौली',
  somna: 'सोमना',
  south: 'दक्षिण',
  suar: 'स्वार',
  sugar: 'चीनी',
  sugarcane: 'गन्ना',
  sultanpur: 'सुल्तानपुर',
  surjan: 'सुर्जन',
  syohara: 'स्योहारा',
  talheri: 'तलहेड़ी',
  tanda: 'टांडा',
  tappal: 'टप्पल',
  tarai: 'तराई',
  tatiri: 'टटीरी',
  thakurdwara: 'ठाकुरद्वारा',
  thana: 'थाना',
  tigri: 'तिगरी',
  tikri: 'टिकरी',
  titawi: 'तितावी',
  titron: 'तीतरों',
  tube: 'ट्यूब',
  ujhari: 'उझारी',
  umri: 'उमरी',
  unchagaon: 'ऊंचागांव',
  unn: 'ऊन',
  valley: 'घाटी',
  vegetable: 'सब्ज़ी',
  well: 'कुआं',
  west: 'पश्चिम',
  wheat: 'गेहूँ',
  yamuna: 'यमुना',
  zone: 'ज़ोन',
};

const STRESS_DRIVER_HI: Record<string, string> = {
  'Crop Ripening Phenology': 'फसल पकने की अवस्था',
  'Extreme Heat & Soil Moisture Deficit': 'तेज़ गर्मी और मिट्टी में नमी की कमी',
  'High Temperature (>35C)': 'उच्च तापमान (>35°C)',
  'Inter-Season Transition': 'फसल बदलाव का समय',
  'None (Optimal Agro-Environment)': 'कोई तनाव नहीं (अनुकूल मौसम)',
  'Normal Seasonal Growth': 'सामान्य मौसमी बढ़वार',
  'Root-Zone Soil Drought': 'जड़ों के पास सूखापन',
};

const FIELD_STATE_HI: Record<string, string> = {
  'Moderate Active Growth / Maturation': 'मध्यम सक्रिय बढ़वार / पकने की अवस्था',
  'Dense Healthy Vegetation': 'घनी और स्वस्थ हरियाली',
  'Healthy Active Canopy': 'स्वस्थ और सक्रिय फसल',
  'Sparse Vegetation / Early Emergence': 'कम हरियाली / शुरुआती बढ़वार',
  'Bare Soil / Harvested / Fallow': 'खाली मिट्टी / कटाई के बाद खेत',
  'Active Monitoring': 'लाइव निगरानी जारी',
  Unknown: 'जांच उपलब्ध',
};

const IRRIGATION_URGENCY_HI: Record<string, string> = {
  'High (Schedule Supplemental Irrigation)': 'अधिक (तुरंत सिंचाई की योजना बनाएं)',
  'Moderate (Monitor Root-Zone Moisture)': 'मध्यम (जड़ों की नमी पर नज़र रखें)',
  'Low (Root-Zone Moisture Adequate)': 'कम (जड़ों में पर्याप्त नमी मौजूद)',
};

export function localizeCity(city: string, lang: FarmerLang): string {
  if (lang !== 'hi') return city;
  return CITY_HI[city] ?? city;
}

export function localizeAreaName(area: string, lang: FarmerLang): string {
  if (lang !== 'hi') return area;
  let out = area;
  for (const [pattern, replacement] of AREA_PHRASES_HI) {
    out = out.replace(pattern, replacement);
  }
  return out.replace(/\b[A-Za-z]+\b/g, (word) => AREA_WORD_HI[word.toLowerCase()] ?? word);
}

export function localizeSoilTexture(texture: string, lang: FarmerLang): string {
  if (lang !== 'hi') return texture;
  return SOIL_TEXTURE_HI[texture] ?? texture;
}

export function localizeCropRotation(rotation: string, lang: FarmerLang): string {
  if (lang !== 'hi') return rotation;
  let out = rotation;
  for (const [pattern, replacement] of CROP_TOKENS_HI) {
    out = out.replace(pattern, replacement);
  }
  return out;
}

export function localizeStressDriver(driver: string, lang: FarmerLang): string {
  if (lang !== 'hi') return driver;
  return STRESS_DRIVER_HI[driver] ?? driver;
}

export function localizeFieldState(state: string, lang: FarmerLang): string {
  if (lang !== 'hi') return state;
  if (FIELD_STATE_HI[state]) return FIELD_STATE_HI[state];
  const lower = state.toLowerCase();
  if (lower.includes('dense') || lower.includes('healthy')) return 'घनी व स्वस्थ फसल';
  if (lower.includes('moderate')) return 'मध्यम बढ़वार / परिपक्वता';
  if (lower.includes('sparse') || lower.includes('early')) return 'कम हरियाली / शुरुआती फसल';
  if (lower.includes('bare') || lower.includes('fallow')) return 'खाली मिट्टी / कटाई के बाद';
  return state;
}

export function localizeIrrigationUrgency(urgency: string, lang: FarmerLang): string {
  if (lang !== 'hi') return urgency;
  if (IRRIGATION_URGENCY_HI[urgency]) return IRRIGATION_URGENCY_HI[urgency];
  const lower = urgency.toLowerCase();
  if (lower.includes('high')) return 'अधिक (शीघ्र सिंचाई करें)';
  if (lower.includes('moderate')) return 'मध्यम (जड़ों की नमी जांचें)';
  if (lower.includes('low')) return 'कम (मिट्टी की नमी पर्याप्त)';
  return urgency;
}

export function localizeCornerName(corner: string, lang: FarmerLang, shortForm = false): string {
  if (lang !== 'hi') return corner;
  const upper = corner.toUpperCase();
  if (upper === 'NW' || corner === 'North-West') return shortForm ? 'उ-प' : 'उत्तर-पश्चिम';
  if (upper === 'NE' || corner === 'North-East') return shortForm ? 'उ-पू' : 'उत्तर-पूर्व';
  if (upper === 'SW' || corner === 'South-West') return shortForm ? 'द-प' : 'दक्षिण-पश्चिम';
  if (upper === 'SE' || corner === 'South-East') return shortForm ? 'द-पू' : 'दक्षिण-पूर्व';
  return corner;
}

export function localizePriorityName(prio: BackendPriority | 'auto', lang: FarmerLang): string {
  if (lang !== 'hi') {
    const enMap: Record<BackendPriority | 'auto', string> = {
      auto: 'Auto',
      save_water: 'Save Water',
      soil_n2: 'Strong Soil',
      pest_break: 'Break Pests',
      cash_income: 'Best Income',
    };
    return enMap[prio];
  }
  const hiMap: Record<BackendPriority | 'auto', string> = {
    auto: 'स्वचालित',
    save_water: 'पानी बचाएं',
    soil_n2: 'मजबूत मिट्टी',
    pest_break: 'कीट रोकें',
    cash_income: 'बेहतर कमाई',
  };
  return hiMap[prio];
}

export function localizeHeadlineSummary(
  lang: FarmerLang,
  fallbackEnglish: string,
  params: {
    city: string;
    currentCrop: string;
    prediction: Agent2PredictionOutput | null;
    rotations: ZoneRotationsResponse | null;
  }
): string {
  if (lang !== 'hi') return fallbackEnglish;
  const cityHi = localizeCity(params.city, 'hi');
  const cropHi = localizeCropRotation(params.currentCrop, 'hi');
  const status = params.rotations?.farmer_verdict?.suitability_status;
  const driver = params.prediction?.stress_diagnosis?.predicted_driver;

  if (status === 'NOT IDEAL' && driver) {
    return `${cityHi} में अभी ${cropHi} पर '${localizeStressDriver(driver, 'hi')}' का जोखिम अधिक है; पानी बचाने के लिए कम सिंचाई वाला फसल चक्र चुनें।`;
  }
  if (status === 'MODERATE RISK' && driver) {
    return `${cityHi} में ${cropHi} पर '${localizeStressDriver(driver, 'hi')}' का असर है। सिंचाई पर ध्यान दें या मजबूत फसल चक्र अपनाएं।`;
  }
  if (params.rotations) {
    return `${cityHi} में ${cropHi} वर्तमान मौसम के अनुकूल है, हालांकि पानी बचाने या मिट्टी की ताकत बढ़ाने के लिए वैकल्पिक फसल चक्र बेहतर हो सकते हैं।`;
  }
  return 'ताज़ा NASA नमी, मौसम और फसल चक्र सलाह देखने के लिए ज़ोन 1 का क्षेत्र चुनें या लाइव जांच चलाएं।';
}

export function localizeQuadrantAction(
  lang: FarmerLang,
  fallbackEnglish: string | undefined,
  params: {
    currentCrop: string;
    weakestZone?: string;
    bestAltCrop?: string;
  }
): string | undefined {
  if (lang !== 'hi') return fallbackEnglish;
  const weakHi = params.weakestZone ? localizeCornerName(params.weakestZone, 'hi') : null;
  const firstCrop = localizeCropRotation(params.currentCrop.split('/')[0]?.trim() || params.currentCrop, 'hi');
  if (weakHi) {
    const altNote = params.bestAltCrop
      ? ` अगली बुवाई के लिए '${localizeCropRotation(params.bestAltCrop, 'hi')}' पर विचार करें।`
      : '';
    return `संभावित उपज नुकसान से बचने के लिए ${weakHi} कोने (${firstCrop}) में ज़रूरत के अनुसार सिंचाई करें।${altNote}`;
  }
  if (params.bestAltCrop) {
    return `अगले मौसम के लिए '${localizeCropRotation(params.bestAltCrop, 'hi')}' एक संतुलित और फायदेमंद विकल्प है।`;
  }
  return fallbackEnglish;
}

export function localizeRotationReason(item: RankedRotationStrategy, district: string, lang: FarmerLang): string {
  if (lang !== 'hi') return item.why_suggested;
  if (item.rank === 1) {
    return 'तुलना के लिए आपके इस क्षेत्र का वर्तमान फसल चक्र आधार के रूप में उपयोग किया गया है।';
  }
  const cityHi = localizeCity(district, 'hi');
  const whyLower = item.why_suggested.toLowerCase();
  const matchedPrio = whyLower.includes('save_water')
    ? 'पानी बचाएं'
    : whyLower.includes('soil_n2')
      ? 'मजबूत मिट्टी'
      : whyLower.includes('pest_break')
        ? 'कीट रोकें'
        : whyLower.includes('cash_income')
          ? 'बेहतर कमाई'
          : 'प्राथमिकता';
  const proofText = whyLower.includes('already proven')
    ? `${cityHi} में पहले से सफल`
    : 'ज़ोन-1 के अन्य जिलों में सफल प्रमाणित';
  return `'${matchedPrio}' लक्ष्य के अनुरूप (${proofText})।`;
}

export function localizeTradeoffs(tradeoffs: RankedRotationStrategy['tradeoffs'], lang: FarmerLang) {
  if (lang !== 'hi') return tradeoffs;

  const translateWater = (s: string) => {
    const l = s.toLowerCase();
    if (l.includes('high water')) return 'उच्च सिंचाई मांग';
    if (l.includes('moderate water')) return 'मध्यम सिंचाई मांग';
    const pctMatch = s.match(/([\d.]+)%/);
    if (pctMatch && l.includes('saves')) return `~${pctMatch[1]}% पानी की बचत`;
    if (pctMatch && l.includes('more water')) return `${pctMatch[1]}% अधिक पानी मांग`;
    return s;
  };
  const translateN2 = (s: string) => {
    const l = s.toLowerCase();
    if (l.includes('restores')) return 'दालों से मिट्टी में नाइट्रोजन बढ़ती है';
    if (l.includes('depletes')) return 'मिट्टी की नाइट्रोजन कम होती है — खाद जरूरी';
    return 'संतुलित नाइट्रोजन आवश्यकता';
  };
  const translatePest = (s: string) => {
    const l = s.toLowerCase();
    if (l.includes('3-crop')) return '3-फसल चक्र से कीट व रोग रुकते हैं';
    if (l.includes('diversified')) return 'विविध फसल चक्र — कम कीट जोखिम';
    if (l.includes('higher pest')) return 'लगातार एक फसल से कीट बढ़ने का खतरा';
    return 'कीट-रोग में मध्यम राहत';
  };
  const translateCash = (s: string) => {
    const l = s.toLowerCase();
    if (l.includes('high-value') || l.includes('strong market')) return 'नकदी व सब्ज़ी से बेहतर मुनाफा';
    if (l.includes('reliable')) return 'अनाज व तिलहन का भरोसेमंद बाज़ार';
    return 'स्थिर बाज़ार आय';
  };

  return {
    water: translateWater(tradeoffs.water),
    nitrogen_n2: translateN2(tradeoffs.nitrogen_n2),
    pest_cycle: translatePest(tradeoffs.pest_cycle),
    cash_income: translateCash(tradeoffs.cash_income),
  };
}

export function localizeWorkflowNodeMeta(
  nodeId: string,
  fallbackLabel: string,
  fallbackSummary: string,
  status: string,
  lang: FarmerLang
): { label: string; summary: string; status: string } {
  if (lang !== 'hi') {
    return { label: fallbackLabel, summary: fallbackSummary, status };
  }
  const labelMap: Record<string, string> = {
    agent1_sync: 'एजेंट 1 · सैटेलाइट व मौसम सिंक',
    sentinel2: 'सेंटिनल-2 (10m)',
    soilgrids: 'ISRIC मिट्टी प्रोफ़ाइल',
    dem_terrain: 'भू-ढलान (DEM)',
    live_weather: '14 दिन मौसम',
    agent2_predict: 'एजेंट 2 · तनाव विश्लेषण (ML)',
    agent3_rotation: 'एजेंट 3 · फसल चक्र इंजन',
    agent4_ollama: 'AI एजेंट · सलाहकार (Ollama)',
    kafka: 'Kafka · ऑडिट और लॉगिंग',
    main_agent: 'मुख्य पर्यवेक्षक व खतरा जांच',
  };
  const statusMap: Record<string, string> = {
    idle: 'तैयार',
    running: 'चालू',
    success: 'सफल',
    degraded: 'वैकल्पिक',
    error: 'त्रुटि',
  };
  const cleanSummary =
    fallbackSummary === 'Waiting for trigger' ? 'जांच चलाने की प्रतीक्षा में' : fallbackSummary;

  return {
    label: labelMap[nodeId] ?? fallbackLabel,
    summary: cleanSummary,
    status: statusMap[status.toLowerCase()] ?? status,
  };
}
