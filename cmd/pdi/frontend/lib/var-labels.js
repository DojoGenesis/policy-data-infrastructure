/* PDIVarLabels: Spanish names for the measures the API serves, plain unit
   labels in both languages, and Spanish census-tract names.

   The API returns English names and raw unit codes ("percent_share",
   "percentile", "count"). Pages that show them on a Spanish URL read them
   through this file, so a Spanish reader never sees an English measure name
   or a unit code.

   window.PDIVarLabels = {
     name(id, lang, fallback)  -> Spanish name for a measure id when lang is
                                  'es' and the id is known; otherwise the
                                  fallback (the API's own English name), or
                                  the id turned into words when there is none.
     hasName(id)               -> true when a Spanish name exists for the id.
     unit(unit, lang)          -> a plain label for a unit code, never the raw
                                  code. An unknown code gives ''.
     source(name, lang)        -> Spanish name for a data source's English name.
     tractName(name, lang)     -> 'Census Tract 1.01' -> 'Sección censal 1.01'
                                  on Spanish pages; unchanged in English.
   }

   Names follow the review-fix terms sheet: ingreso mediano del hogar,
   sección censal, carga del costo de vivienda, sentence case. Nothing here
   makes a network call. */
(function () {
  'use strict';

  var NAMES_ES = {
    /* ACS */
    median_household_income: 'Ingreso mediano del hogar',
    median_household_income_moe: 'Margen de error del ingreso mediano del hogar',
    poverty_rate: 'Tasa de pobreza',
    uninsured_rate: 'Tasa de personas sin seguro médico',
    total_population: 'Población total',
    total_population_race: 'Población total (tabla de raza)',
    pop_black: 'Población negra o afroamericana sola',
    pop_hispanic_latino: 'Población hispana o latina',
    pop_white_non_hispanic: 'Población blanca sola, no hispana ni latina',
    housing_units_cost_burden: 'Total de unidades de vivienda (tabla de carga del costo de vivienda)',
    educ_bachelors: 'Título de licenciatura',
    educ_masters: 'Título de maestría',
    educ_professional: 'Título profesional',
    educ_doctorate: 'Título de doctorado',
    educ_total_25plus: 'Población de 25 años o más',
    /* CDC PLACES */
    cdc_access2: 'Sin cobertura de seguro médico',
    cdc_binge: 'Consumo excesivo de alcohol (prevalencia)',
    cdc_bphigh: 'Presión arterial alta (prevalencia)',
    cdc_casthma: 'Asma actual (prevalencia)',
    cdc_csmoking: 'Fumadores actuales (prevalencia)',
    cdc_diabetes: 'Diabetes diagnosticada (prevalencia)',
    cdc_mhlth: 'Días de mala salud mental',
    cdc_obesity: 'Obesidad (prevalencia)',
    cdc_phlth: 'Días de mala salud física',
    /* CDC SVI */
    cdc_svi_overall: 'CDC SVI: vulnerabilidad general',
    cdc_svi_socioeconomic: 'CDC SVI, tema 1: condición socioeconómica',
    cdc_svi_household: 'CDC SVI, tema 2: características del hogar',
    cdc_svi_racial_ethnic: 'CDC SVI, tema 3: condición de minoría racial y étnica',
    cdc_svi_housing_transport: 'CDC SVI, tema 4: tipo de vivienda y transporte',
    svi_total_population: 'Población total (CDC SVI)',
    /* FBI, FCC */
    fbi_property_crime_rate: 'Tasa de delitos contra la propiedad',
    fbi_violent_crime_rate: 'Tasa de delitos violentos',
    fcc_broadband_access_pct: 'Tasa de acceso a banda ancha',
    fcc_multiple_providers_pct: 'Varios proveedores de banda ancha',
    /* USDA */
    usda_food_desert: 'Designación de desierto alimentario (proporción de la población)',
    usda_food_low_access_10mi: 'Población con acceso limitado (zona rural, 10 millas)',
    usda_food_low_access_1mi: 'Población con acceso limitado (zona urbana, 1 milla)',
    usda_food_population: 'Población (base FARA 2010)',
    usda_food_snap_count: 'Personas que reciben SNAP',
    usda_lila: 'Sección censal de bajos ingresos y poco acceso a alimentos',
    usda_low_access_10mi: 'Poco acceso a alimentos a 10 millas',
    usda_low_access_1mi: 'Poco acceso a alimentos a 1 milla',
    usda_population: 'Población de la sección censal',
    usda_poverty_rate: 'Tasa de pobreza (USDA)',
    usda_snap_authorized: 'Tiendas autorizadas para SNAP',
    usda_urban_flag: 'Indicador de sección censal urbana',
    /* Ids that appear only in the cluster (LISA) analyses */
    pct_poc: 'Personas de color (% de residentes)',
    median_hh_income: 'Ingreso mediano del hogar',
    pct_cost_burdened: 'Hogares con carga del costo de vivienda (%)'
  };

  /* English names for ids that are not in the variable catalog. */
  var NAMES_EN = {
    pct_poc: 'People of color (% of residents)',
    median_hh_income: 'Median household income',
    pct_cost_burdened: 'Households with a housing cost burden (%)'
  };

  var BRACKETS_EN = ['income under $20,000', 'income $20,000 to $34,999', 'income $35,000 to $49,999', 'income $50,000 to $74,999', 'income $75,000 or more'];
  var BRACKETS_ES = ['ingreso menor de $20,000', 'ingreso de $20,000 a $34,999', 'ingreso de $35,000 a $49,999', 'ingreso de $50,000 a $74,999', 'ingreso de $75,000 o más'];

  var UNITS = {
    percent: { en: 'percent', es: 'porcentaje' },
    percent_share: { en: 'share of the population', es: 'proporción de la población' },
    dollars: { en: 'dollars', es: 'dólares' },
    count: { en: 'count', es: 'recuento' },
    /* The CDC SVI values are each county's percentile among the 72 Wisconsin
       counties (every value is a whole number of 71 steps), so the set is named. */
    percentile: { en: 'percentile among Wisconsin counties (0 to 1)', es: 'percentil entre los condados de Wisconsin (de 0 a 1)' },
    rate_per_100k: { en: 'rate per 100,000 people', es: 'tasa por cada 100,000 personas' },
    per_1000_households: { en: 'per 1,000 households', es: 'por cada 1,000 hogares' },
    flag: { en: 'yes or no', es: 'sí o no' },
    ratio: { en: 'ratio', es: 'razón' },
    index: { en: 'index', es: 'índice' },
    '%': { en: 'percent', es: 'porcentaje' },
    '$': { en: 'dollars', es: 'dólares' }
  };

  var SOURCES_ES = {
    'American Community Survey 5-Year Estimates': 'Encuesta sobre la Comunidad Estadounidense (ACS), estimaciones de 5 años',
    'CDC PLACES: Local Data for Better Health': 'CDC PLACES: datos locales para mejorar la salud',
    'CDC/ATSDR Social Vulnerability Index (SVI)': 'Índice de Vulnerabilidad Social (SVI) de CDC/ATSDR',
    'FBI NIBRS Crime Data': 'Datos de delitos NIBRS del FBI',
    'FCC Broadband Access Data (Form 477)': 'Datos de acceso a banda ancha de la FCC (formulario 477)',
    'USDA Food Access Research Atlas': 'Atlas de investigación del acceso a alimentos del USDA',
    'EPA EJScreen': 'EPA EJScreen'
  };

  function isEs(lang) { return lang === 'es'; }

  function words(id) {
    return String(id == null ? '' : id).replace(/_/g, ' ').replace(/^\w/, function (c) { return c.toUpperCase(); });
  }

  function bracket(id, es) {
    var m = /^(owner|renter)_cost_burden_30pct_([1-5])$/.exec(id || '');
    if (!m) return null;
    var i = parseInt(m[2], 10) - 1;
    var owner = m[1] === 'owner';
    if (es) {
      return (owner ? 'Hogares propietarios que pagan 30% o más de su ingreso en vivienda: ' : 'Hogares inquilinos que pagan 30% o más de su ingreso en vivienda: ') + BRACKETS_ES[i];
    }
    return (owner ? 'Owner households paying 30% or more of income on housing: ' : 'Renter households paying 30% or more of income on housing: ') + BRACKETS_EN[i];
  }

  function hasName(id) {
    return Object.prototype.hasOwnProperty.call(NAMES_ES, id) || !!bracket(id, true);
  }

  function name(id, lang, fallback) {
    if (isEs(lang)) {
      var b = bracket(id, true);
      if (b) return b;
      if (Object.prototype.hasOwnProperty.call(NAMES_ES, id)) return NAMES_ES[id];
    } else if (Object.prototype.hasOwnProperty.call(NAMES_EN, id) && !fallback) {
      return NAMES_EN[id];
    }
    return fallback || NAMES_EN[id] || words(id);
  }

  function unit(u, lang) {
    if (u == null || u === '') return '';
    var e = UNITS[String(u).toLowerCase()];
    if (!e) return '';
    return isEs(lang) ? e.es : e.en;
  }

  function source(n, lang) {
    if (!n) return '';
    if (isEs(lang) && Object.prototype.hasOwnProperty.call(SOURCES_ES, n)) return SOURCES_ES[n];
    return n;
  }

  function tractName(n, lang) {
    if (n == null) return '';
    var s = String(n);
    if (!isEs(lang)) return s;
    return s.replace(/^(?:Census\s+)?Tract\s+/i, 'Sección censal ');
  }

  window.PDIVarLabels = { name: name, hasName: hasName, unit: unit, source: source, tractName: tractName };
})();
