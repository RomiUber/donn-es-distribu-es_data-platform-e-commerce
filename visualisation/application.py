"""Interface locale de consultation des tables Delta du projet e-commerce."""
from pathlib import Path
import altair as alt
import pandas as pd
import streamlit as st

from donnees import RACINE, couches, parcours, requete, tables, version

st.set_page_config(page_title='E-commerce · Data Platform', page_icon='◈', layout='wide',
                   initial_sidebar_state='expanded')
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Manrope:wght@500;600;700;800&display=swap');
.stApp { background: #f7f8f6; color: #17241f; }
html, body, [class*="css"], [data-testid="stAppViewContainer"] { font-family: 'DM Sans', sans-serif; }
h1,h2,h3 { font-family: 'Manrope', sans-serif; letter-spacing: -0.035em; color: #14251e; }
[data-testid="stSidebar"] { background: #142d25; }
[data-testid="stSidebar"] * { color: #e7f2eb; }
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] * { color: #b6cbbd; }
[data-testid="stSidebar"] [data-baseweb="radio"] { gap: .45rem; }
[data-testid="stSidebar"] [data-testid="stRadio"] label { padding: .35rem; }
[data-testid="stMainBlockContainer"] { max-width: 1440px; padding-top: 2rem; }
[data-testid="stMetric"] { background: white; border: 1px solid #e3ebe5; border-radius: 14px; padding: 1.05rem 1.2rem; }
[data-testid="stMetricLabel"] { color: #63786c; }
[data-testid="stMetricValue"] { color: #153a2b; font-family: 'Manrope', sans-serif; }
.eyebrow { color:#56806a; text-transform:uppercase; font-weight:700; font-size:.72rem; letter-spacing:.14em; margin-bottom:.2rem; }
.intro { color:#667b70; font-size:1.04rem; margin-top:-.6rem; margin-bottom:1.4rem; }
.side-brand { font-family:Manrope,sans-serif; font-size:1.2rem; font-weight:800; letter-spacing:-.03em; }
.side-sub { color:#a9c5b4 !important; font-size:.82rem; padding:0 0 1.4rem; }
.note { background:#e9f2eb; border-left:3px solid #6ca683; border-radius:4px 10px 10px 4px; padding:.8rem 1rem; color:#365846; font-size:.9rem; margin:.4rem 0 1.2rem; }
</style>
""", unsafe_allow_html=True)


@st.cache_data(ttl=15, show_spinner=False)
def lire(path, sql, version_delta):
    return requete(Path(path), sql)


def consulter(path, sql):
    if not (path / '_delta_log').is_dir():
        return None
    return lire(str(path), sql, version(path))


def entete(surtitre, titre, description):
    st.markdown(f'<div class="eyebrow">{surtitre}</div>', unsafe_allow_html=True)
    st.title(titre)
    st.markdown(f'<p class="intro">{description}</p>', unsafe_allow_html=True)


def nombre(value):
    return f'{int(value or 0):,}'.replace(',', ' ')


def montant(value):
    return f'{float(value or 0):,.2f}'.replace(',', ' ').replace('.', ',')


def graphique_ligne(df, col, titre):
    chart = (alt.Chart(df).mark_area(line={'color': '#397e59', 'strokeWidth': 2.5},
                                     color=alt.Gradient(gradient='linear', stops=[
                                         alt.GradientStop(color='#b8dcc4', offset=0),
                                         alt.GradientStop(color='#f7fbf8', offset=1)], x1=1, x2=1, y1=0, y2=1))
             .encode(x=alt.X('jour:T', title=None), y=alt.Y(f'{col}:Q', title=titre),
                     tooltip=[alt.Tooltip('jour:T', title='Jour'), alt.Tooltip(f'{col}:Q', title=titre, format=',.2f')])
             .properties(height=245))
    st.altair_chart(chart, width='stretch')


def tableau_de_bord():
    entete('Vue d’ensemble', 'Tableau de bord', 'Les indicateurs historiques de votre plateforme e-commerce.')
    historiques = {k: v for k, v in parcours().items() if (v / 'gold').is_dir() and 'Streaming' not in k}
    if not historiques:
        st.info('Aucune table Gold historique disponible. Lancez d’abord le pipeline batch du lakehouse.')
        return
    choix = st.selectbox('Parcours historique', list(historiques), help='Un seul parcours est utilisé à la fois.')
    base = historiques[choix]
    ventes = consulter(base / 'gold/ventes_journalieres', 'SELECT * FROM donnees ORDER BY jour')
    commandes = consulter(base / 'gold/commandes_journalieres', 'SELECT * FROM donnees ORDER BY jour')
    popularite = consulter(base / 'gold/popularite_produits',
                           'SELECT product_id, categorie, nombre_interactions FROM donnees ORDER BY nombre_interactions DESC LIMIT 10')
    if ventes is None or commandes is None or popularite is None:
        st.warning('Une ou plusieurs tables Gold sont absentes de ce parcours.')
        return
    if ventes.empty and commandes.empty:
        st.info('Les tables Gold de ce parcours sont vides.')
        return
    dates = pd.concat([pd.to_datetime(ventes['jour']), pd.to_datetime(commandes['jour'])]).dropna()
    if dates.empty:
        st.info('Aucune date exploitable dans les indicateurs Gold.')
        return
    debut, fin = dates.min().date(), dates.max().date()
    periode = st.date_input('Période', value=(debut, fin), min_value=debut, max_value=fin,
                            help='La popularité des produits couvre toute la période disponible.')
    if not isinstance(periode, (list, tuple)) or len(periode) != 2:
        st.info('Sélectionnez une date de début et une date de fin.')
        return
    def filtrer(df):
        jours = pd.to_datetime(df['jour']).dt.date
        return df[(jours >= periode[0]) & (jours <= periode[1])]
    ventes, commandes = filtrer(ventes), filtrer(commandes)
    total_ca = ventes['chiffre_affaires'].sum() if not ventes.empty else 0
    total_payees = ventes['commandes_payees'].sum() if not ventes.empty else 0
    total_commandes = commandes['nombre_commandes'].sum() if not commandes.empty else 0
    m1, m2, m3, m4 = st.columns(4)
    m1.metric('Chiffre d’affaires', montant(total_ca), help='Commandes payées associées à au moins un paiement valide.')
    m2.metric('Commandes payées', nombre(total_payees))
    m3.metric('Toutes les commandes', nombre(total_commandes))
    m4.metric('Panier moyen payé', montant(total_ca / total_payees if total_payees else 0))
    st.caption('Montants du parcours historique sélectionné, sans devise précisée dans les données. Les flux streaming ne sont pas inclus.')
    a, b = st.columns([1.5, 1], gap='large')
    with a:
        st.subheader('Chiffre d’affaires par jour')
        if ventes.empty:
            st.info('Aucune vente sur cette période.')
        else:
            graphique_ligne(ventes, 'chiffre_affaires', 'Chiffre d’affaires')
    with b:
        st.subheader('Produits les plus actifs')
        st.caption('Toutes interactions confondues · période complète')
        if popularite.empty:
            st.info('Aucune interaction disponible.')
        else:
            chart = (alt.Chart(popularite).mark_bar(cornerRadiusEnd=4, color='#6aa47d')
                     .encode(y=alt.Y('product_id:N', sort='-x', title=None),
                             x=alt.X('nombre_interactions:Q', title='Interactions'),
                             tooltip=['product_id', 'categorie', 'nombre_interactions']).properties(height=260))
            st.altair_chart(chart, width='stretch')
    st.subheader('Commandes par jour')
    if not commandes.empty:
        graphique_ligne(commandes, 'nombre_commandes', 'Commandes')


def exploration():
    entete('Données', 'Exploration du lakehouse', 'Consultez les tables Bronze, Silver et Gold, ainsi que les rejets.')
    st.markdown('<div class="note">Chaque parcours est indépendant. Les tables affichent la dernière version Delta disponible.</div>', unsafe_allow_html=True)
    catalogue = parcours()
    choix = st.selectbox('Parcours', list(catalogue))
    disponibles = couches(catalogue[choix])
    if not disponibles:
        st.info('Aucune couche disponible pour ce parcours.')
        return
    a, b, c = st.columns([1, 2, 1])
    couche = a.selectbox('Couche', list(disponibles))
    repertoire = tables(disponibles[couche])
    if not repertoire:
        st.info('Aucune table Delta trouvée dans cette couche.')
        return
    table = b.selectbox('Table', list(repertoire))
    limite = c.selectbox('Lignes affichées', [25, 50, 100, 500, 1000], index=1)
    chemin = repertoire[table]
    infos = consulter(chemin, 'SELECT COUNT(*) AS nombre FROM donnees')
    apercu = consulter(chemin, f'SELECT * FROM donnees LIMIT {int(limite)}')
    st.caption(f"{nombre(infos.iloc[0]['nombre'])} lignes au total · version Delta {version(chemin)} · aperçu limité à {limite} lignes")
    st.dataframe(apercu, width='stretch', hide_index=True)
    st.caption('L’ordre de l’aperçu n’est pas garanti. Les données restent en lecture seule.')


def streaming():
    entete('Flux & fiabilité', 'Streaming et qualité', 'Suivez les commandes, les paiements et les événements rejetés.')
    base = RACINE / 'donnees_streaming_etape11'
    commandes = consulter(base / 'silver/commandes', 'SELECT COUNT(*) AS n FROM donnees')
    paiements = consulter(base / 'silver/paiements', 'SELECT COUNT(*) AS n FROM donnees')
    rejets = consulter(base / 'rejets/evenements', 'SELECT COUNT(*) AS n FROM donnees')
    rapprochement = consulter(base / 'silver/rapprochement_commandes_paiements',
                              'SELECT etat, COUNT(*) AS nombre FROM donnees GROUP BY etat ORDER BY nombre DESC')
    if any(v is None for v in (commandes, paiements, rejets, rapprochement)):
        st.info('Les tables streaming de l’étape 11 ne sont pas toutes disponibles. Démarrez son traitement pour les créer.')
        return
    m1, m2, m3, m4 = st.columns(4)
    m1.metric('Commandes valides', nombre(commandes.iloc[0]['n']))
    m2.metric('Paiements contrôlés', nombre(paiements.iloc[0]['n']),
              help='Paiements ayant passé les contrôles, y compris les paiements au statut échoué.')
    m3.metric('Messages rejetés', nombre(rejets.iloc[0]['n']))
    attente = rapprochement.loc[rapprochement['etat'] == 'commande_en_attente', 'nombre'].sum()
    m4.metric('Commandes en attente', nombre(attente))
    st.markdown('<div class="note">Une commande en attente peut encore recevoir un paiement. Un paiement sans commande peut arriver avant celle-ci.</div>', unsafe_allow_html=True)
    a, b = st.columns([1, 1], gap='large')
    with a:
        st.subheader('État des rapprochements')
        if rapprochement.empty:
            st.info('Aucun rapprochement disponible.')
        else:
            noms = {'paiement_valide': 'Paiement valide', 'paiement_echoue': 'Paiement échoué',
                    'commande_en_attente': 'Commande en attente', 'paiement_sans_commande': 'Paiement sans commande',
                    'montant_incoherent': 'Montant incohérent'}
            vue = rapprochement.copy()
            vue['état'] = vue['etat'].map(lambda x: noms.get(x, x))
            st.bar_chart(vue.set_index('état')['nombre'], color='#6aa47d', height=250)
        st.caption('Un même numéro de commande peut apparaître plusieurs fois si plusieurs paiements existent.')
    with b:
        st.subheader('Motifs des rejets')
        motifs = consulter(base / 'rejets/evenements',
                            'SELECT motif, COUNT(*) AS nombre FROM donnees GROUP BY motif ORDER BY nombre DESC')
        if motifs.empty:
            st.info('Aucun événement rejeté.')
        else:
            st.dataframe(motifs, width='stretch', hide_index=True)
        st.caption('Les rejets conservent le message d’origine et sa position Kafka.')
    st.subheader('Rapprochements récents')
    details = consulter(base / 'silver/rapprochement_commandes_paiements',
                        'SELECT * FROM donnees ORDER BY COALESCE(date_paiement, date_commande) DESC LIMIT 100')
    st.dataframe(details, width='stretch', hide_index=True)
    st.subheader('Derniers rejets')
    details_rejets = consulter(base / 'rejets/evenements',
                              'SELECT * FROM donnees ORDER BY kafka_timestamp DESC LIMIT 100')
    st.dataframe(details_rejets, width='stretch', hide_index=True)
    st.caption('Les tables s’actualisent à mesure que le traitement de l’étape 11 les met à jour ; cette page ne démarre pas le flux.')


with st.sidebar:
    st.markdown('<div class="side-brand">◈ &nbsp;E-commerce</div><div class="side-sub">DATA PLATFORM &nbsp; / &nbsp; LOCAL</div>', unsafe_allow_html=True)
    st.caption('NAVIGATION')
    page = st.radio('Navigation', ['Tableau de bord', 'Exploration du lakehouse', 'Streaming et qualité'],
                    label_visibility='collapsed')
    st.divider()
    if st.button('↻  Actualiser les données', width='stretch'):
        st.cache_data.clear()
        st.rerun()
    st.caption('Lecture seule · tables Delta locales')

try:
    {'Tableau de bord': tableau_de_bord, 'Exploration du lakehouse': exploration,
     'Streaming et qualité': streaming}[page]()
except Exception as exc:
    st.error(f'Impossible de lire les données : {exc}')
    st.caption('Vérifiez que la table est accessible et compatible avec le lecteur Delta utilisé par l’application.')
