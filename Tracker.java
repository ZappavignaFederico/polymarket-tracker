import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.*;

/**
 * Segue le scommesse di un wallet Polymarket, leggendo solo la blockchain Polygon.
 *
 *   java Tracker.java 0xWALLET             soglia predefinita ($1000)
 *   java Tracker.java 0xWALLET 500         altro wallet, soglia $500
 *
 * Come fa a non perdersi niente:
 *   1. ASCOLTO   due nodi mandano ogni eseguito via WebSocket appena entra in un blocco.
 *   2. CONTROLLO ogni 10 secondi rilegge gli ultimi blocchi e aggiunge quello che
 *                l'ascolto avesse perso (connessione caduta, PC in standby...).
 *   3. RETE      se il wallet paga e riceve quote senza un eseguito conosciuto, avvisa lo
 *                stesso: puo' essere una combo, un accordo privato o un nuovo contratto di Polymarket.
 *   4. MEMORIA   l'ultimo blocco controllato e' salvato su file: al riavvio recupera
 *                quello che e' successo a tracker spento (fino a 3 giorni).
 *
 * La soglia vale per il singolo ordine: i pezzi si sommano finche' l'ordine si riempie, e l'avviso
 * parte appena il totale la supera. Se poi cresce ancora di almeno un'altra soglia, quando si
 * ferma arriva un solo aggiornamento con il totale finale.
 *
 * Per gli avvisi su Telegram imposta TELEGRAM_TOKEN e TELEGRAM_CHAT_ID,
 * altrimenti usa le notifiche del desktop (notify-send, solo Linux).
 */
public class Tracker {

    static String WALLET = "0x0000000000000000000000000000000000000000";   // passalo come primo argomento
    static BigDecimal SOGLIA = new BigDecimal("1000");

    static final String[] NODI = {
            "https://polygon-bor-rpc.publicnode.com",
            "https://polygon.drpc.org",
            "https://polygon.api.onfinality.io/public"};
    static final String[] NODI_WS = {
            "wss://polygon-bor-rpc.publicnode.com",
            "wss://polygon.drpc.org"};

    static final long CONTROLLO_MS = 10_000;     // ogni quanto rilegge gli ultimi blocchi
    static final long BLOCCHI_SICUREZZA = 5;     // il controllo sta un po' indietro, l'ascolto no
    static final long BLOCCHI_RILETTI = 40;      // sovrapposizione, se un nodo era in ritardo
    static final long SILENZIO_MS = 20_000;      // WebSocket muto per tanto: si riconnette
    static final long QUIETE_MS = 300_000;       // ordine fermo da tanto: si considera finito
    static final long AGGIORNA_MS = 1_800_000;   // ordine che non si ferma mai: aggiorna ogni 30 minuti
    static final boolean AVVISA_VENDITE = false; // true = avvisa anche quando il wallet vende
    static final long RITARDO_S = 120;           // piu' vecchia di cosi': "recuperata"
    static final long BLOCCHI_AL_GIORNO = 57_600;

    // Contratti (docs.polymarket.com/resources/contracts)
    static final String CTF = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045";
    static final String POSITION_MANAGER = "0x006f54f7f9a22e0000cc2ab60031000000ae9fef";
    static final String PUSD = "0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb";
    static final String EXCHANGE_V3 = "0xe3333700ca9d93003f00f0f71f8515005f6c00aa";
    static final String EXCHANGES = "\"0xe111180000d2663c0091e4f400237545b87b996b\","
            + "\"0xe2222d279d744050d28e00520010520000310f59\",\"" + EXCHANGE_V3 + "\"";

    // OrderFilled formato nuovo: (orderHash*, maker*, taker*, side, tokenId, dato, ricevuto, commissione, builder, metadata)
    static final String ORDER_FILLED = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee";
    // OrderFilled formato vecchio: (orderHash*, maker*, taker*, makerAssetId, takerAssetId, dato, ricevuto, commissione)
    static final String ORDER_FILLED_V1 = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6";
    static final String ORDER_FILLED_TUTTI = "[\"" + ORDER_FILLED + "\",\"" + ORDER_FILLED_V1 + "\"]";
    static final String TRANSFER_SINGLE = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62";
    static final String TRANSFER_BATCH = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb";
    static final String TRANSFER_ERC20 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

    static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    static final ExecutorService AVVISI = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "avvisi"); t.setDaemon(true); return t; });
    static final boolean DEBUG = Boolean.getBoolean("debug");

    record Log(String contratto, long blocco, long orario, String tx, List<String> topics, String data, boolean annullato) {}

    /** Un pezzo di ordine eseguito in una transazione. */
    record Eseguito(String ordine, String tx, long blocco, long orario, boolean vendita, BigInteger token,
                    BigInteger quote, BigInteger dollari, BigInteger commissione, String contratto, boolean noto) {
        String chiave() { return tx + ordine; }
        /** Quanto e' uscito dal wallet (acquisto, commissione inclusa) o quanto valeva la vendita. */
        BigInteger importo() { return vendita ? dollari : dollari.add(commissione); }
    }

    /** Un ordine con tutti i suoi pezzi. */
    static class Ordine {
        final Map<String, Eseguito> pezzi = new LinkedHashMap<>();
        BigInteger importo = BigInteger.ZERO, quote = BigInteger.ZERO;
        BigInteger avvisato = BigInteger.ZERO;   // importo gia' comunicato
        long ultimoPezzo, ultimoAvviso;
        boolean cambiato;                        // cresciuto dopo l'ultimo avviso
        Eseguito primo, ultimoNuovo;

        void aggiungi(Eseguito e, int segno) {
            BigInteger s = BigInteger.valueOf(segno);
            importo = importo.add(e.importo().multiply(s));
            quote = quote.add(e.quote().multiply(s));
        }
        boolean sopraSoglia() { return new BigDecimal(importo, 6).compareTo(SOGLIA) >= 0; }
    }

    // Stato condiviso: si tocca solo dentro metodi synchronized
    static final Map<String, Ordine> ORDINI = new LinkedHashMap<>();
    static final Map<String, String> TX_SCONOSCIUTE = new HashMap<>();   // tx -> chiave ordine provvisorio
    static final Set<String> TX_NOTE = new HashSet<>();
    static long confine;            // fino a questo blocco e' storia: si conta, ma non si avvisa

    public static void main(String[] args) throws Exception {
        if (args.length > 0) WALLET = args[0].toLowerCase();
        if (args.length > 1) SOGLIA = new BigDecimal(args[1]);
        if (args.length == 0) {
            System.err.println("Uso: java Tracker.java 0xWALLET [soglia]");
            System.exit(1);
        }
        if (!WALLET.matches("0x[0-9a-f]{40}")) throw new IllegalArgumentException("wallet non valido: " + WALLET);

        long testa = insisti(Tracker::ultimoBlocco);
        long mezzanotte = LocalDate.now().atStartOfDay(ZoneId.systemDefault()).toEpochSecond();
        Path file = Path.of("tracker-" + WALLET + ".blocco");
        long salvato = leggiBlocco(file, testa);
        confine = salvato > 0 ? salvato : testa;

        for (String url : NODI_WS) avvia("ascolto " + url, () -> ascolta(url));
        // A parte: su un wallet molto attivo ci mette minuti, e ne' l'ascolto ne' il controllo devono aspettare
        avvia("storia", () -> leggiStoria(testa - BLOCCHI_AL_GIORNO, mezzanotte));

        System.out.println("Wallet " + WALLET + ", soglia $" + SOGLIA);
        if (salvato > 0) System.out.println("Recupero quello che e' successo a tracker spento (" + (testa - salvato) + " blocchi)...");
        System.out.println("Seguo le nuove scommesse (Ctrl+C per uscire). Intanto leggo le ultime 24 ore...");
        long controllato = confine;   // il primo giro di controllo recupera il periodo a tracker spento
        while (true) {
            Thread.sleep(1000);
            aggiornamenti();
            if (System.currentTimeMillis() - ultimoControllo < CONTROLLO_MS) continue;
            ultimoControllo = System.currentTimeMillis();
            try {
                long nuovo = ultimoBlocco();
                if (nuovo <= controllato) continue;
                controlla(controllato + 1 - BLOCCHI_RILETTI, nuovo);
                recuperate();
                controllato = nuovo;
                salvaBlocco(file, nuovo);
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {   // qualunque errore: si riprova dallo stesso blocco
                System.err.println(ora() + " errore, riprovo: " + e);
            }
        }
    }

    static long ultimoControllo;

    interface Lavoro { void esegui() throws Exception; }

    static void avvia(String nome, Lavoro l) {
        Thread t = new Thread(() -> {
            try { l.esegui(); } catch (Exception e) { System.err.println(ora() + " " + nome + " interrotto: " + e); }
        }, nome);
        t.setDaemon(true);
        t.start();
    }

    /** Dal piu' recente al piu' vecchio: serve per i totali degli ordini iniziati prima e per l'elenco di oggi. */
    static void leggiStoria(long da, long mezzanotte) throws Exception {
        for (long f = confine; f >= da; f -= 2000) {
            long a = f, i = Math.max(da, f - 1999);
            insisti(() -> { controlla(i, a); return 0; });
            Thread.sleep(300);   // i nodi gratuiti hanno un limite di richieste
        }
        mostraAperte(mezzanotte);
    }

    // ---------- ordini ----------

    /** Registra un pezzo, una volta sola da qualunque parte arrivi, e avvisa se l'ordine supera la soglia. */
    static synchronized void registra(Eseguito e, String fonte) {
        if (e.noto()) {
            TX_NOTE.add(e.tx());
            String provvisorio = TX_SCONOSCIUTE.remove(e.tx());
            if (provvisorio != null) ORDINI.remove(provvisorio);
        } else if (TX_NOTE.contains(e.tx())) return;
        if (e.vendita() && !AVVISA_VENDITE) return;

        Ordine o = ORDINI.computeIfAbsent(e.ordine(), k -> new Ordine());
        if (o.pezzi.putIfAbsent(e.chiave(), e) != null) return;
        if (!e.noto()) TX_SCONOSCIUTE.put(e.tx(), e.ordine());
        if (o.primo == null) o.primo = e;
        boolean giaGrande = o.ultimoNuovo == null && o.sopraSoglia();   // era gia' sopra soglia prima dell'avvio
        o.aggiungi(e, 1);

        boolean nuovo = e.blocco() > confine;
        if (nuovo) o.ultimoNuovo = e;
        if (nuovo || o.avvisato.signum() > 0) {
            o.ultimoPezzo = System.currentTimeMillis();
            o.cambiato = true;
        }
        if (DEBUG) System.out.println("PEZZO " + System.currentTimeMillis() + " " + e.tx() + " " + e.ordine() + " "
                + e.orario() + " " + (e.vendita() ? "SELL" : "BUY") + " " + new BigDecimal(e.importo(), 6) + " " + fonte);
        // Quelli recuperati in ritardo aspettano la fine del giro, per dare subito il totale giusto
        boolean inRitardo = System.currentTimeMillis() / 1000 - e.orario() > RITARDO_S;
        if (nuovo && !inRitardo && o.avvisato.signum() == 0 && o.sopraSoglia())
            avvisa(giaGrande ? "aggiornata" : "nuova", o, e, fonte);
    }

    /** La catena ha annullato un blocco (raro): il pezzo si toglie, e se rientra verra' ricontato. */
    static synchronized void annulla(Eseguito e) {
        Ordine o = ORDINI.get(e.ordine());
        if (o != null && o.pezzi.remove(e.chiave(), e)) {
            o.aggiungi(e, -1);
            System.err.println(ora() + " blocco annullato dalla rete, tolto il pezzo " + e.tx());
        }
    }

    /** Fine di un giro di controllo: avvisa per quello recuperato in ritardo. */
    static synchronized void recuperate() {
        for (Ordine o : ORDINI.values())
            if (o.ultimoNuovo != null && o.avvisato.signum() == 0 && o.sopraSoglia())
                avvisa("recuperata", o, o.ultimoNuovo, "controllo");
    }

    /** Totale finale degli ordini cresciuti dopo l'avviso, e pulizia di quelli vecchi. */
    static synchronized void aggiornamenti() {
        long adesso = System.currentTimeMillis();
        for (Ordine o : ORDINI.values())
            if (o.cambiato && o.avvisato.signum() > 0
                    && new BigDecimal(o.importo.subtract(o.avvisato), 6).compareTo(SOGLIA) >= 0
                    && (adesso - o.ultimoPezzo >= QUIETE_MS || adesso - o.ultimoAvviso >= AGGIORNA_MS))
                avvisa("aggiornata", o, null, null);
        if (ORDINI.size() > 50_000) {
            long limite = adesso / 1000 - 3 * 86_400;
            ORDINI.values().removeIf(o -> o.pezzi.values().stream().allMatch(e -> e.orario() < limite));
            TX_NOTE.clear();
            for (Ordine o : ORDINI.values()) for (Eseguito e : o.pezzi.values()) if (e.noto()) TX_NOTE.add(e.tx());
        }
    }

    static void avvisa(String tipo, Ordine o, Eseguito e, String fonte) {
        String cosa = o.primo.vendita() ? "vendita" : "scommessa";
        String titolo = switch (tipo) {
            case "nuova" -> "Nuova " + cosa;
            case "recuperata" -> "Nuova " + cosa + " (recuperata)";
            default -> (o.primo.vendita() ? "Vendita" : "Scommessa") + " aggiornata";
        };
        o.cambiato = false;
        o.avvisato = o.importo;
        o.ultimoAvviso = System.currentTimeMillis();
        if (DEBUG) System.out.println("AVVISO " + tipo + " " + o.primo.ordine() + " " + new BigDecimal(o.importo, 6));
        String msg = messaggio(titolo, o);
        System.out.println("\n" + msg);
        if (e != null) System.out.printf(Locale.ROOT, "[%s, %.1fs dopo il blocco, da %s, tx %s]%n",
                ora(), System.currentTimeMillis() / 1000.0 - e.orario(), fonte, e.tx());
        AVVISI.execute(() -> notifica(msg));   // Telegram lento non deve fermare l'ascolto
    }

    /**
     * Esempio:
     *   Nuova scommessa
     *   Importo: $1500.00
     *   Quota: 1.67 (prezzo 60¢)
     *   Riempito finora in 4 pezzi            (solo se piu' di uno)
     *   Profilo: https://polymarket.com/profile/...
     */
    static String messaggio(String titolo, Ordine o) {
        StringBuilder m = new StringBuilder(titolo);
        m.append("\nImporto: $").append(new BigDecimal(o.importo, 6).setScale(2, RoundingMode.HALF_UP).toPlainString());
        if (o.quote.signum() > 0 && o.importo.signum() > 0) {
            // Prezzo medio di tutto l'ordine, commissione inclusa
            BigDecimal prezzo = new BigDecimal(o.importo).divide(new BigDecimal(o.quote), 6, RoundingMode.HALF_UP);
            if (prezzo.signum() > 0) {
                BigDecimal quota = BigDecimal.ONE.divide(prezzo, 2, RoundingMode.HALF_UP);
                BigDecimal centesimi = prezzo.multiply(BigDecimal.valueOf(100)).setScale(1, RoundingMode.HALF_UP).stripTrailingZeros();
                m.append("\nQuota: ").append(quota).append(" (prezzo ").append(centesimi.toPlainString()).append("¢)");
            }
        }
        if (o.pezzi.size() > 1) m.append("\nRiempito finora in ").append(o.pezzi.size()).append(" pezzi");
        if (!o.primo.noto()) m.append("\nATTENZIONE: non passa dai contratti di scambio conosciuti (combo, accordo privato o contratto nuovo)");
        m.append("\nProfilo: https://polymarket.com/profile/").append(WALLET).append("?tab=positions");
        return m.toString();
    }

    static void mostraAperte(long mezzanotte) throws Exception {
        List<Ordine> oggi = new ArrayList<>();
        synchronized (Tracker.class) {
            for (Ordine o : ORDINI.values())
                if (!o.primo.vendita() && o.sopraSoglia() && o.pezzi.values().stream().anyMatch(e -> e.orario() >= mezzanotte)) oggi.add(o);
        }
        System.out.println("\nScommesse da $" + SOGLIA + "+ di oggi ancora aperte:");
        int aperte = 0;
        for (Ordine o : oggi) {
            if (insisti(() -> saldo(o.primo.contratto(), o.primo.token())).signum() <= 0) continue;
            aperte++;
            synchronized (Tracker.class) { System.out.println("\n" + messaggio("Scommessa aperta di oggi", o)); }
        }
        System.out.println("\nAperte oggi: " + aperte);
    }

    // ---------- 1. ascolto ----------

    static void ascolta(String url) {
        String nome = URI.create(url).getHost();
        long pausa = 1000;
        while (true) {
            Ascolto a = new Ascolto(nome);
            WebSocket ws = null;
            try {
                ws = HTTP.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10))
                        .buildAsync(URI.create(url), a).get(15, TimeUnit.SECONDS);
                ws.sendText("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_subscribe\",\"params\":[\"logs\",{\"address\":["
                        + EXCHANGES + "],\"topics\":[" + ORDER_FILLED_TUTTI + ",null," + wallet32() + "]}]}", true).get(10, TimeUnit.SECONDS);
                // Un messaggio per blocco: serve solo a sapere che la connessione e' viva
                ws.sendText("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"eth_subscribe\",\"params\":[\"newHeads\"]}", true).get(10, TimeUnit.SECONDS);
                while (a.errore == null && System.currentTimeMillis() - a.ultimo < SILENZIO_MS) {
                    Thread.sleep(500);
                    if (a.confermate >= 2) pausa = 1000;
                }
                System.err.println(ora() + " " + nome + ": " + (a.errore != null ? a.errore : "muto") + ", mi ricollego");
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                System.err.println(ora() + " " + nome + " non raggiungibile: " + e);
            } finally {
                if (ws != null) ws.abort();
            }
            try { Thread.sleep(pausa); } catch (InterruptedException e) { return; }
            pausa = Math.min(30_000, pausa * 2);
        }
    }

    static class Ascolto implements WebSocket.Listener {
        final String nome;
        final StringBuilder testo = new StringBuilder();
        volatile long ultimo = System.currentTimeMillis();
        volatile String errore;
        volatile int confermate;

        Ascolto(String nome) { this.nome = nome; }

        @Override public CompletionStage<?> onText(WebSocket ws, CharSequence parte, boolean fine) {
            ultimo = System.currentTimeMillis();
            testo.append(parte);
            if (fine) {
                String m = testo.toString();
                testo.setLength(0);
                try {
                    if (m.contains("\"error\"")) errore = m.substring(0, Math.min(200, m.length()));
                    else if (m.contains(ORDER_FILLED) || m.contains(ORDER_FILLED_V1)) for (Log l : leggiLog(m)) {
                        Eseguito e = eseguito(l);
                        if (e == null) continue;
                        if (l.annullato()) annulla(e); else registra(e, nome);
                    }
                    else if (!m.contains("\"eth_subscription\"")) confermate++;
                } catch (Exception e) {   // un messaggio strano non deve fermare l'ascolto: ci pensa il controllo
                    System.err.println(ora() + " messaggio illeggibile da " + nome + ": " + e);
                }
            }
            ws.request(1);
            return null;
        }
        @Override public CompletionStage<?> onClose(WebSocket ws, int codice, String motivo) { errore = "chiuso " + codice + " " + motivo; return null; }
        @Override public void onError(WebSocket ws, Throwable t) { errore = t.toString(); }
    }

    // ---------- 2 e 3. controllo e rete di sicurezza ----------

    /** Rilegge i blocchi da..a. Legge a pezzi, rimpicciolendoli se il nodo li rifiuta. */
    static void controlla(long da, long a) throws Exception {
        long passo = 2000;
        for (long i = da; i <= a; ) {
            long f = Math.min(a, i + passo - 1);
            try {
                controllaPezzo(i, f);
            } catch (IOException e) {
                if (passo <= 50) throw e;
                passo /= 2;
                continue;
            }
            i = f + 1;
        }
    }

    static void controllaPezzo(long da, long a) throws Exception {
        for (Log l : logs(da, a, EXCHANGES, ORDER_FILLED_TUTTI + ",null," + wallet32())) {
            Eseguito e = eseguito(l);
            if (e != null) registra(e, "controllo");
        }

        // Quote arrivate senza un eseguito conosciuto. topics = [evento, operatore, da, a]
        Map<String, Log> primoLog = new LinkedHashMap<>();
        Map<String, Map<BigInteger, BigInteger>> quotePerTx = new HashMap<>();
        for (Log l : logs(da, a, "\"" + CTF + "\",\"" + POSITION_MANAGER + "\"",
                "[\"" + TRANSFER_SINGLE + "\",\"" + TRANSFER_BATCH + "\"],null,null," + wallet32())) {
            if (txNota(l.tx())) continue;
            primoLog.putIfAbsent(l.tx(), l);
            Map<BigInteger, BigInteger> q = quotePerTx.computeIfAbsent(l.tx(), x -> new LinkedHashMap<>());
            if (l.topics().get(0).equalsIgnoreCase(TRANSFER_SINGLE)) {
                q.merge(parola(l.data(), 0), parola(l.data(), 1), BigInteger::add);
            } else {
                int ids = parola(l.data(), 0).intValueExact() / 32, val = parola(l.data(), 1).intValueExact() / 32;
                int n = parola(l.data(), ids).intValueExact();
                for (int k = 1; k <= n; k++) q.merge(parola(l.data(), ids + k), parola(l.data(), val + k), BigInteger::add);
            }
        }
        // Con uno "split" si ricevono insieme Si' e No: non e' una scommessa
        primoLog.keySet().removeIf(tx -> quotePerTx.get(tx).size() != 1);
        if (primoLog.isEmpty()) return;

        Map<String, BigInteger> pagato = new HashMap<>();
        for (Log l : logs(da, a, "\"" + PUSD + "\"", "\"" + TRANSFER_ERC20 + "\"," + wallet32()))
            pagato.merge(l.tx(), parola(l.data(), 0), BigInteger::add);
        for (Log l : primoLog.values()) {
            BigInteger spesa = pagato.getOrDefault(l.tx(), BigInteger.ZERO);
            if (spesa.signum() == 0) continue;
            var q = quotePerTx.get(l.tx()).entrySet().iterator().next();
            registra(new Eseguito("sconosciuto-" + l.tx(), l.tx(), l.blocco(), l.orario(), false, q.getKey(), q.getValue(),
                    spesa, BigInteger.ZERO, l.contratto(), false), "rete di sicurezza");
        }
    }

    static synchronized boolean txNota(String tx) { return TX_NOTE.contains(tx); }

    /**
     * Decodifica un OrderFilled del wallet.
     *   nuovo:  dati = [lato (0 acquisto, 1 vendita), token, dato, ricevuto, commissione, ...]
     *   vecchio: dati = [asset dato, asset ricevuto, dato, ricevuto, commissione]  (asset 0 = dollari)
     */
    static Eseguito eseguito(Log l) {
        if (l.topics().size() < 4) return null;
        boolean vecchio = l.topics().get(0).equalsIgnoreCase(ORDER_FILLED_V1);
        if (!vecchio && !l.topics().get(0).equalsIgnoreCase(ORDER_FILLED)) return null;
        if (!l.topics().get(2).toLowerCase().endsWith(WALLET.substring(2))) return null;
        boolean vendita = parola(l.data(), 0).signum() != 0;   // nuovo: lato 1; vecchio: da' quote invece di dollari
        BigInteger token = vecchio && vendita ? parola(l.data(), 0) : parola(l.data(), 1);
        BigInteger dato = parola(l.data(), 2), ricevuto = parola(l.data(), 3);
        return new Eseguito(l.topics().get(1), l.tx(), l.blocco(), l.orario(), vendita, token,
                vendita ? dato : ricevuto, vendita ? ricevuto : dato, parola(l.data(), 4),
                l.contratto().equals(EXCHANGE_V3) ? POSITION_MANAGER : CTF, true);
    }

    // ---------- 4. memoria ----------

    /** Ultimo blocco controllato prima dello spegnimento, 0 se non c'e'. Al massimo 3 giorni fa. */
    static long leggiBlocco(Path file, long testa) {
        try {
            long b = Long.parseLong(Files.readString(file).trim());
            return Math.min(testa, Math.max(b, testa - 3 * BLOCCHI_AL_GIORNO));
        } catch (IOException | NumberFormatException e) {
            return 0;
        }
    }

    static void salvaBlocco(Path file, long blocco) {
        try {
            Path nuovo = Path.of(file + ".tmp");
            Files.writeString(nuovo, Long.toString(blocco));
            Files.move(nuovo, file, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            System.err.println("Blocco non salvato: " + e);
        }
    }

    // ---------- blockchain ----------

    static String wallet32() { return "\"0x" + "0".repeat(24) + WALLET.substring(2) + "\""; }

    /** Ultimo blocco per il controllo, un po' indietro perche' gli ultimissimi possono ancora cambiare. */
    static long ultimoBlocco() throws Exception {
        return esadecimale(campo(chiama("eth_blockNumber", "[]"), "result")) - BLOCCHI_SICUREZZA;
    }

    /** balanceOf(wallet, token) sul contratto delle quote. */
    static BigInteger saldo(String contratto, BigInteger token) throws Exception {
        String data = "0x00fdd58e" + "0".repeat(24) + WALLET.substring(2) + hex64(token);
        return parola(campo(chiama("eth_call", "[{\"to\":\"" + contratto + "\",\"data\":\"" + data + "\"},\"latest\"]"), "result"), 0);
    }

    static List<Log> logs(long da, long a, String contratti, String topics) throws Exception {
        return leggiLog(chiama("eth_getLogs", "[{\"fromBlock\":\"0x%x\",\"toBlock\":\"0x%x\",\"address\":[%s],\"topics\":[%s]}]"
                .formatted(da, a, contratti, topics)));
    }

    // Ogni log e' un oggetto JSON senza oggetti annidati: basta una regex
    static final Pattern LOG = Pattern.compile("\\{[^{}]*\"topics\"\\s*:\\s*\\[([^\\]]*)\\][^{}]*\\}");
    static final Pattern TOPIC = Pattern.compile("0x[0-9a-fA-F]{64}");
    static final Pattern ANNULLATO = Pattern.compile("\"removed\"\\s*:\\s*true");

    static List<Log> leggiLog(String json) throws IOException {
        List<Log> out = new ArrayList<>();
        Matcher m = LOG.matcher(json);
        while (m.find()) {
            List<String> t = new ArrayList<>();
            Matcher x = TOPIC.matcher(m.group(1));
            while (x.find()) t.add(x.group());
            String log = m.group();
            long blocco = esadecimale(campo(log, "blockNumber"));
            long orario = log.contains("\"blockTimestamp\"") ? esadecimale(campo(log, "blockTimestamp")) : orarioBlocco(blocco);
            out.add(new Log(campo(log, "address").toLowerCase(), blocco, orario,
                    campo(log, "transactionHash").toLowerCase(), t, campo(log, "data"), ANNULLATO.matcher(log).find()));
        }
        return out;
    }

    static final Map<Long, Long> ORARI = new ConcurrentHashMap<>();

    /** Orario di un blocco (secondi Unix), per i nodi che non lo mettono nei log. Una chiamata per blocco, poi cache. */
    static long orarioBlocco(long blocco) throws IOException {
        Long t = ORARI.get(blocco);
        if (t != null) return t;
        try {
            t = esadecimale(campo(chiama("eth_getBlockByNumber", "[\"0x%x\",false]".formatted(blocco)), "timestamp"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrotto");
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException(e);
        }
        if (ORARI.size() > 200_000) ORARI.clear();
        ORARI.put(blocco, t);
        return t;
    }

    /** Prova i nodi a turno finche' uno risponde bene. */
    static volatile int nodo = 0;

    static String chiama(String metodo, String params) throws Exception {
        String corpo = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"" + metodo + "\",\"params\":" + params + "}";
        List<String> errori = new ArrayList<>();
        for (int k = 0; k < NODI.length; k++) {
            int n = nodo;
            String url = NODI[n];
            try {
                var res = HTTP.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(20))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(corpo)).build(), HttpResponse.BodyHandlers.ofString());
                String b = res.body();
                if (res.statusCode() == 200 && b.contains("\"result\"") && !b.contains("\"error\"")) return b;
                errori.add(url + " HTTP " + res.statusCode() + " " + b.substring(0, Math.min(150, b.length())));
            } catch (IOException e) {
                errori.add(url + " " + e);
            }
            nodo = (n + 1) % NODI.length;
        }
        throw new IOException(String.join(" | ", errori));
    }

    /** Ripete finche' riesce: all'avvio un nodo che fa i capricci non deve chiudere il programma. */
    static <T> T insisti(Callable<T> c) throws Exception {
        while (true) {
            try {
                return c.call();
            } catch (IOException e) {
                System.err.println(ora() + " errore, riprovo tra 5 secondi: " + e.getMessage());
                Thread.sleep(5000);
            }
        }
    }

    // ---------- piccoli aiuti ----------

    static final Map<String, Pattern> CAMPI = new ConcurrentHashMap<>();

    static String campo(String json, String nome) throws IOException {
        Matcher m = CAMPI.computeIfAbsent(nome, n -> Pattern.compile("\"" + n + "\"\\s*:\\s*\"(0x[0-9a-fA-F]*)\"")).matcher(json);
        if (!m.find()) throw new IOException("campo mancante: " + nome);
        return m.group(1);
    }

    static long esadecimale(String s) { return Long.parseLong(s.substring(2), 16); }

    /** I numeri sulla blockchain sono blocchi da 64 caratteri esadecimali: legge l'i-esimo. */
    static BigInteger parola(String data, int i) {
        return new BigInteger(data.substring(2 + i * 64, 2 + (i + 1) * 64), 16);
    }

    static String hex64(BigInteger v) {
        String h = v.toString(16);
        return "0".repeat(64 - h.length()) + h;
    }

    static LocalTime ora() { return LocalTime.now().withNano(0); }

    // ---------- notifiche ----------

    /** Gira su un thread a parte. Se Telegram non risponde riprova, cosi' un avviso non va perso. */
    static void notifica(String msg) {
        String token = System.getenv("TELEGRAM_TOKEN"), chat = System.getenv("TELEGRAM_CHAT_ID");
        boolean telegram = token != null && chat != null && !token.isBlank() && !chat.isBlank();
        for (int prova = 1; prova <= 5; prova++) {
            try {
                if (!telegram) {
                    new ProcessBuilder("notify-send", "Polymarket", msg).start();
                    return;
                }
                String form = "chat_id=" + URLEncoder.encode(chat, StandardCharsets.UTF_8)
                        + "&text=" + URLEncoder.encode(msg, StandardCharsets.UTF_8);
                var res = HTTP.send(HttpRequest.newBuilder(URI.create("https://api.telegram.org/bot" + token + "/sendMessage"))
                        .timeout(Duration.ofSeconds(20)).header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(HttpRequest.BodyPublishers.ofString(form)).build(), HttpResponse.BodyHandlers.ofString());
                if (res.statusCode() == 200) return;
                System.err.println("Telegram: " + res.body());
                if (res.statusCode() != 429 && res.statusCode() < 500) return;   // token o chat sbagliati: inutile insistere
            } catch (IOException e) {
                System.err.println("Notifica non inviata: " + e.getMessage());
                if (!telegram) return;
            } catch (InterruptedException e) {
                return;
            }
            try { Thread.sleep(prova * 3000L); } catch (InterruptedException e) { return; }
        }
    }
}
