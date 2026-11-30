# BandiRadar Lazio — Open Data Feed (`bandiradar-lazio-data`)

Feed JSON pre-elaborati, normalizzati e aggiornati automaticamente 2 volte al giorno tramite **GitHub Actions** per l'app mobile **BandiRadar Lazio** (VS Creazioni).

## Architettura Zero-Cost & Zero-Downtime

L'app mobile non interroga mai direttamente i portali istituzionali: scarica un feed JSON compatto servito tramite **jsDelivr CDN** con cache offline locale.

- Endpoint CDN target: `https://cdn.jsdelivr.net/gh/enzoses/bandiradar-lazio-data@main/data/feed.json`

## Fonti Ufficiali Aggregate

1. **inPA — Portale del Reclutamento** (`portale.inpa.gov.it`, `regioneId=7` Lazio) — Concorsi pubblici e selezioni PA nel Lazio.
2. **Lazio Europa** (`lazioeuropa.it`) — Bandi Regionali, FESR, FSE+, PSR/CSR Agricoltura, PNRR, PAR GOL, Cultura, Giovani, Associazioni.
3. **Regione Lazio — Documentazione & BURL** (`regione.lazio.it/jsonapi`) — Bandi e Avvisi con scadenza attiva (`documento--documentazione`) e sintesi bisettimanale dei concorsi sul BURL (`concorso_bur`).
4. **Lazio Innova** (`lazioinnova.it`) — Delta bandi imprese, PMI, startup e professionisti deduplicati su Lazio Europa.
5. **DiSCo Lazio** (`laziodisco.it`) — Borse di studio e contributi studenti universitari.

> **Disclaimer:** BandiRadar Lazio è un'applicazione indipendente sviluppata da **VS Creazioni** e non è affiliata né ufficialmente approvata da Regione Lazio, Lazio Innova o dal Dipartimento della Funzione Pubblica (inPA).
