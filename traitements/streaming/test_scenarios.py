"""Publie un doublon, une ligne invalide et un événement volontairement très tardif."""
import json
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers='127.0.0.1:9092', acks='all',
                         key_serializer=lambda v: v.encode(),
                         value_serializer=lambda v: json.dumps(v).encode())
now = datetime.now(timezone.utc)
iso = lambda x: x.isoformat(timespec='milliseconds')
event = {'event_id': 'TEST-ETAPE9-DOUBLON', 'user_id': 'U000001', 'product_id': 'P00042',
         'session_id': 'TEST-SESSION', 'event_type': 'view', 'event_ts': iso(now), 'ts_envoi': iso(now)}
producer.send('clicks', key='U000001', value=event)
producer.send('clicks', key='U000001', value=event)
invalid = {**event, 'event_id': 'TEST-ETAPE9-INVALIDE', 'product_id': None}
producer.send('clicks', key='U000001', value=invalid)
late = {**event, 'event_id': 'TEST-ETAPE9-TARDIF', 'event_ts': iso(now - timedelta(hours=1))}
producer.send('clicks', key='U000001', value=late)
pay = {'payment_id': 'TEST-ETAPE9-PAIEMENT', 'order_id': 'TEST-ETAPE9-COMMANDE',
       'montant': 19.90, 'statut': 'valide', 'event_ts': iso(now), 'ts_envoi': iso(now)}
producer.send('payments', key=pay['order_id'], value=pay)
producer.send('payments', key=pay['order_id'], value=pay)
producer.flush()
producer.close()
print('Publié : 4 clics dont un doublon, un invalide, un très tardif ; 2 paiements identiques.')
print('Ces identifiants sont fixes : ne pas relancer ce test sur les mêmes checkpoints.')
