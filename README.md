# Polymarket Wallet Tracker

Un programma Java che segue le scommesse di un wallet Polymarket e manda un avviso su Telegram quando ne piazza una sopra una certa soglia.

Non usa le API di Polymarket: legge direttamente la blockchain **Polygon** tramite nodi RPC pubblici e gratuiti. È un unico file, senza dipendenze esterne (solo la libreria standard di Java 21).

## Come funziona

1. **Ascolto in tempo reale.** Si iscrive via WebSocket agli eventi `OrderFilled` degli exchange di Polymarket, filtrati sul wallet.
2. **Controllo periodico.** Ogni 10 secondi rilegge gli ultimi blocchi con `eth_getLogs`, per recuperare quello che l'ascolto avesse perso (connessione caduta, standby...).
3. **Rete di sicurezza.** Se il wallet paga in pUSD e riceve quote senza un `OrderFilled` conosciuto, avvisa lo stesso.
4. **Memoria.** Salva l'ultimo blocco controllato, così al riavvio recupera fino a 3 giorni di attività.

I pezzi dello stesso ordine si sommano: l'avviso parte quando il totale dell'ordine supera la soglia.

All'avvio mostra anche le scommesse sopra soglia fatte oggi e ancora aperte (saldo letto con `balanceOf`).

### Esempio di avviso

```
Nuova scommessa
Importo: $1500.00
Quota: 1.67 (prezzo 60¢)
Profilo: https://polymarket.com/profile/0x...
```

La quota è calcolata come `1 / prezzo medio`, commissioni incluse.

## Requisiti

- Java 21 o superiore
- Un bot Telegram (facoltativo: senza, usa le notifiche del desktop con `notify-send`)

## Uso

```bash
java Tracker.java 0xINDIRIZZO_WALLET          # soglia predefinita: $1000
java Tracker.java 0xINDIRIZZO_WALLET 500      # soglia personalizzata
```

L'indirizzo del wallet è quello che compare nell'URL `polymarket.com/profile/0x...`.

### Avvisi su Telegram

1. Crea un bot con [@BotFather](https://t.me/BotFather) e copia il token.
2. Scrivi un messaggio al bot, poi apri `https://api.telegram.org/bot<TOKEN>/getUpdates` per leggere il tuo chat ID.
3. Copia `avvia.sh.example` in `avvia.sh`, inserisci token, chat ID e wallet, e avvialo:

```bash
cp avvia.sh.example avvia.sh
chmod +x avvia.sh
./avvia.sh
```

`avvia.sh` è escluso da git perché contiene il token.

## Limiti

- Non mostra il nome del mercato: i metadati (squadre, lega, orario) non sono sulla blockchain in forma leggibile. L'avviso contiene il link al profilo.
- I nodi pubblici gratuiti hanno limiti di richieste: il programma ne prova diversi a turno.
- Funziona solo finché è acceso.

## Dettagli tecnici

- JSON-RPC via `java.net.http.HttpClient`, WebSocket con `java.net.http.WebSocket`
- Decodifica ABI manuale dei log (`TransferSingle`, `TransferBatch`, `OrderFilled` in entrambi i formati, `Transfer` ERC-20)
- Thread separati per ascolto, lettura dello storico e invio delle notifiche
