from __future__ import annotations

from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    ReplyKeyboardMarkup,
)

from config.assets import ASSETS
from config.capital_profiles import CAPITAL_PROFILES
from config.leverage_profiles import LEVERAGE_PROFILES
from config.mode import MODE_PROFILES
from config.risk_profiles import (
    RISK_PROFILES,
    RiskType,
    get_fixed_profiles,
    get_percentage_profiles,
)
from config.strategies import STRATEGIES
from config.timeframe_profiles import (
    MONITOR_TIMEFRAMES,
    TIMEFRAME_PROFILES,
)
from config.trading_mode import TradingEnvironment
from telegram.env_labels import format_environment_badge
from core.slot_registry import DEMO_SLOTS, LIVE_SLOTS, PAPER_SLOTS


class TelegramMenus:
    """
    Menus et claviers du bot Telegram.
    """

    @staticmethod
    def main_menu() -> ReplyKeyboardMarkup:
        """
        Menu principal permanent (ReplyKeyboardMarkup).
        """
        keyboard = [
            [
                "▶ Start",
                "⏹ Stop",
            ],
            [
                "📊 Status",
                "📈 Positions",
            ],
            [
                "💰 Trades",
                "📡 Signals",
            ],
            [
                "⚙ Config",
                "💰 Capital",
            ],
            [
                "📉 PnL",
                "🛠 Admin",
            ],
            [
                "❓ Help",
            ],
        ]

        return ReplyKeyboardMarkup(
            keyboard,
            resize_keyboard=True,
            one_time_keyboard=False,
        )

    @staticmethod
    def slots_menu() -> InlineKeyboardMarkup:
        """
        Menu de sélection Mini-Stark : 3 slots DEMO et 3 slots PAPER.
        """
        buttons: list[list[InlineKeyboardButton]] = []

        # DEMO Slots (Mini-Stark : 3 slots exposés — demo-01..demo-03)
        demo_row: list[InlineKeyboardButton] = []
        for slot in DEMO_SLOTS[:3]:
            demo_row.append(
                InlineKeyboardButton(
                    f"🧪 {slot.slot_id}",
                    callback_data=f"cfg_slot:{slot.slot_id}",
                )
            )
            if len(demo_row) == 2:
                buttons.append(demo_row)
                demo_row = []
        if demo_row:
            buttons.append(demo_row)

        # PAPER Slots (Mini-Stark : 3 slots exposés — paper-01..paper-03)
        paper_row: list[InlineKeyboardButton] = []
        for slot in PAPER_SLOTS[:3]:
            paper_row.append(
                InlineKeyboardButton(
                    f"📝 {slot.slot_id} (PAPER)",
                    callback_data=f"cfg_slot:{slot.slot_id}",
                )
            )
            if len(paper_row) == 2:
                buttons.append(paper_row)
                paper_row = []
        if paper_row:
            buttons.append(paper_row)

        buttons.append([
            InlineKeyboardButton("📋 Slots configurés", callback_data="cfg_configured_slots"),
            InlineKeyboardButton("📡 État des flux", callback_data="cfg_streams_status"),
        ])
        buttons.append([
            InlineKeyboardButton("🔄 Rafraîchir", callback_data="cfg_list"),
        ])

        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def slots_menu_for_env(env_code: str) -> InlineKeyboardMarkup:
        """Menu de configuration strictement isolé pour un environnement (paper ou demo)."""
        env_norm = env_code.strip().lower()
        if env_norm == "paper":
            target_slots = PAPER_SLOTS[:3]
            icon = "📝"
            label_env = "Paper Trading"
        elif env_norm == "demo":
            target_slots = DEMO_SLOTS[:3]
            icon = "🧪"
            label_env = "OKX Demo"
        else:
            return InlineKeyboardMarkup([
                [InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home")],
            ])

        buttons: list[list[InlineKeyboardButton]] = []
        for slot in target_slots:
            buttons.append([
                InlineKeyboardButton(
                    f"{icon} {slot.slot_id}",
                    callback_data=f"cfg_slot:{slot.slot_id}",
                )
            ])
        buttons.append([
            InlineKeyboardButton(f"🔙 {label_env}", callback_data=f"dash_env:{env_norm}"),
            InlineKeyboardButton("🏠 Menu", callback_data="dash_home"),
        ])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def market_streams_menu(env_code: str | None = None) -> InlineKeyboardMarkup:
        """
        Clavier pour la vue d'état des flux marché (Spot / Futures).
        """
        back_cb = f"dash_env:{env_code}" if env_code in ("paper", "demo") else "dash_home"
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔄 Actualiser", callback_data="cfg_streams_status"),
                InlineKeyboardButton("🔙 Retour", callback_data=back_cb),
            ]
        ])

    @staticmethod
    def configured_slots_menu(configured_slots: list[Slot], env_code: str | None = None) -> InlineKeyboardMarkup:
        """
        Clavier pour la vue des slots configurés (indépendante).
        Chaque slot configuré possède un bouton cliquable ouvrant directement sa vue de détail.
        """
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []

        for slot in configured_slots:
            num = slot.slot_id.split("-")[-1]
            tag = format_environment_badge(slot.trading_mode)
            row.append(
                InlineKeyboardButton(
                    f"{num} • {slot.slot_id} {tag}",
                    callback_data=f"cfg_slot:{slot.slot_id}",
                )
            )
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)

        back_cb = f"dash_env:{env_code}" if env_code in ("paper", "demo") else "dash_home"
        buttons.append([
            InlineKeyboardButton("🔄 Actualiser", callback_data="cfg_configured_slots"),
            InlineKeyboardButton("🔙 Retour", callback_data=back_cb),
        ])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def slot_details_menu(slot_id: str) -> InlineKeyboardMarkup:
        """
        Clavier d'actions pour un slot spécifique.
        """
        keyboard = [
            [
                InlineKeyboardButton("🪙 Actif", callback_data=f"cfg_edit:{slot_id}:asset"),
                InlineKeyboardButton("🧠 Stratégie", callback_data=f"cfg_edit:{slot_id}:strategy"),
            ],
            [
                InlineKeyboardButton("⏱️ Timeframe Strat.", callback_data=f"cfg_edit:{slot_id}:strat_tf"),
                InlineKeyboardButton("⚙️ Mode (Auto/Man)", callback_data=f"cfg_edit:{slot_id}:mode"),
            ],
            [
                InlineKeyboardButton("📈 HTF", callback_data=f"cfg_edit:{slot_id}:htf"),
                InlineKeyboardButton("📉 LTF", callback_data=f"cfg_edit:{slot_id}:ltf"),
            ],
            [
                InlineKeyboardButton("💰 Capital Max", callback_data=f"cfg_edit:{slot_id}:capital"),
                InlineKeyboardButton("🎯 Type Risque", callback_data=f"cfg_edit:{slot_id}:risk_type"),
            ],
            [
                InlineKeyboardButton("📊 Risque Max", callback_data=f"cfg_edit:{slot_id}:risk_val"),
                InlineKeyboardButton("⚡ Levier Max", callback_data=f"cfg_edit:{slot_id}:leverage"),
            ],
            [
                InlineKeyboardButton("🛡️ Mode TP/SL", callback_data=f"cfg_edit:{slot_id}:tp_sl_mode"),
                InlineKeyboardButton("⚖️ Toggle Break-Even", callback_data=f"cfg_toggle:{slot_id}:be"),
            ],
            [
                InlineKeyboardButton("📈 Toggle Trailing SL", callback_data=f"cfg_toggle:{slot_id}:trail"),
                InlineKeyboardButton("🎯 Toggle Dynamic TP", callback_data=f"cfg_toggle:{slot_id}:dtp"),
            ],
            [
                InlineKeyboardButton("⏱️ SL Monitor TF", callback_data=f"cfg_edit:{slot_id}:sl_tf"),
                InlineKeyboardButton("⏱️ TP Monitor TF", callback_data=f"cfg_edit:{slot_id}:tp_tf"),
            ],
            [
                InlineKeyboardButton("🔢 Positions Max", callback_data=f"cfg_edit:{slot_id}:max_pos"),
                InlineKeyboardButton("🎯 Trades Max", callback_data=f"cfg_edit:{slot_id}:max_trades"),
            ],
        ]
        env_code = "paper" if slot_id.startswith("paper-") else "demo"
        env_label = "Paper" if env_code == "paper" else "Demo"
        keyboard.extend([
            [
                InlineKeyboardButton("🔄 Actualiser", callback_data=f"cfg_slot:{slot_id}"),
                InlineKeyboardButton(f"🔙 Slots {env_label}", callback_data=f"cfg_env:{env_code}"),
            ],
            [
                InlineKeyboardButton("🎯 Contrôles du Slot", callback_data=f"dash_slot:{slot_id}"),
                InlineKeyboardButton("🏠 Menu", callback_data="dash_home"),
            ],
        ])
        if slot_id.startswith("paper-"):
            keyboard.insert(
                4,
                [
                    InlineKeyboardButton(
                        "🏦 Capital initial (Paper)",
                        callback_data=f"cfg_edit:{slot_id}:paper_capital",
                    ),
                ],
            )
        return InlineKeyboardMarkup(keyboard)

    @staticmethod
    def htf_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix indépendant du timeframe supérieur (HTF) supporté par OKX."""
        htf_values = ("15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d")
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []
        for tf in htf_values:
            row.append(
                InlineKeyboardButton(
                    tf.upper(),
                    callback_data=f"cfg_set:{slot_id}:htf:{tf}",
                )
            )
            if len(row) == 4:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def ltf_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix indépendant du timeframe inférieur (LTF) supporté par OKX."""
        ltf_values = ("1m", "3m", "5m", "15m", "30m", "1h")
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []
        for tf in ltf_values:
            row.append(
                InlineKeyboardButton(
                    tf.upper(),
                    callback_data=f"cfg_set:{slot_id}:ltf:{tf}",
                )
            )
            if len(row) == 3:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def paper_initial_capital_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix prédéfinis du capital initial pour un slot Paper (saisie libre également active)."""
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("100 USDT", callback_data=f"cfg_set:{slot_id}:paper_capital:100"),
                InlineKeyboardButton("500 USDT", callback_data=f"cfg_set:{slot_id}:paper_capital:500"),
            ],
            [
                InlineKeyboardButton("1 000 USDT", callback_data=f"cfg_set:{slot_id}:paper_capital:1000"),
                InlineKeyboardButton("2 000 USDT", callback_data=f"cfg_set:{slot_id}:paper_capital:2000"),
            ],
            [
                InlineKeyboardButton("5 000 USDT", callback_data=f"cfg_set:{slot_id}:paper_capital:5000"),
            ],
            [
                InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}"),
            ],
        ])

    @staticmethod
    def tp_sl_mode_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix explicite du mode de gestion TP/SL (FIXED ou DYNAMIC)."""
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔒 FIXED (SL/TP fixes)", callback_data=f"cfg_set:{slot_id}:tp_sl_mode:FIXED"),
                InlineKeyboardButton("⚡ DYNAMIC (BE/Trail/DTP)", callback_data=f"cfg_set:{slot_id}:tp_sl_mode:DYNAMIC"),
            ],
            [
                InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}"),
            ],
        ])

    @staticmethod
    def assets_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix d'actif."""
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []
        for asset in ASSETS:
            row.append(
                InlineKeyboardButton(
                    f"{asset.symbol}",
                    callback_data=f"cfg_set:{slot_id}:asset:{asset.symbol}",
                )
            )
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def strategies_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix de stratégie (Strategy_3 non sélectionnable dans Mini-Stark)."""
        buttons: list[list[InlineKeyboardButton]] = []
        for strat in STRATEGIES:
            if strat.code == "strategy_3":
                continue
            buttons.append([
                InlineKeyboardButton(
                    f"🧠 {strat.name} ({strat.description})",
                    callback_data=f"cfg_set:{slot_id}:strategy:{strat.code}",
                )
            ])
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def strategy_timeframes_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix de profil dual-frame HTF/LTF pour la stratégie."""
        buttons: list[list[InlineKeyboardButton]] = []
        for tf in TIMEFRAME_PROFILES:
            buttons.append([
                InlineKeyboardButton(
                    f"⏱️ {tf.name} [HTF:{tf.htf.upper()} / LTF:{tf.ltf.upper()}]",
                    callback_data=f"cfg_set:{slot_id}:strat_tf:{tf.id}",
                )
            ])
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def monitor_timeframes_choices_menu(slot_id: str, field: str) -> InlineKeyboardMarkup:
        """Choix de timeframe unitaire pour Dynamic SL Monitor ou Dynamic TP Monitor."""
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []
        for tf in MONITOR_TIMEFRAMES:
            row.append(
                InlineKeyboardButton(
                    f"⏱️ {tf.upper()}",
                    callback_data=f"cfg_set:{slot_id}:{field}:{tf}",
                )
            )
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)

        if field == "sl_tf":
            buttons.append([
                InlineKeyboardButton("✏️ Valeur personnalisée", callback_data=f"cfg_prompt:{slot_id}:sl_tf")
            ])

        buttons.append([
            InlineKeyboardButton(
                "❌ Aucun / Désactivé (None)",
                callback_data=f"cfg_set:{slot_id}:{field}:none",
            )
        ])
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def timeframes_choices_menu(slot_id: str, field: str) -> InlineKeyboardMarkup:
        """Méthode de compatibilité : aiguille selon le champ demandé."""
        if field == "strat_tf":
            return TelegramMenus.strategy_timeframes_choices_menu(slot_id)
        return TelegramMenus.monitor_timeframes_choices_menu(slot_id, field)


    @staticmethod
    def modes_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix du mode AUTO / MANUAL."""
        buttons: list[list[InlineKeyboardButton]] = []
        for m in MODE_PROFILES:
            buttons.append([
                InlineKeyboardButton(
                    f"⚙️ {m.name} - {m.description}",
                    callback_data=f"cfg_set:{slot_id}:mode:{m.mode.value}",
                )
            ])
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def capital_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix du capital max alloué."""
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []
        for cap in CAPITAL_PROFILES:
            if cap.custom:
                continue
            row.append(
                InlineKeyboardButton(
                    f"{cap.label}",
                    callback_data=f"cfg_set:{slot_id}:capital:{cap.value}",
                )
            )
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)
        buttons.append([
            InlineKeyboardButton("✏️ Valeur personnalisée", callback_data=f"cfg_prompt:{slot_id}:capital")
        ])
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def risk_type_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix du type de risque (Fixed vs Percentage)."""
        buttons = [
            [
                InlineKeyboardButton("💵 FIXED (Montant fixe USDT)", callback_data=f"cfg_set:{slot_id}:risk_type:fixed"),
            ],
            [
                InlineKeyboardButton("📊 PERCENTAGE (% du Capital)", callback_data=f"cfg_set:{slot_id}:risk_type:percentage"),
            ],
            [
                InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}"),
            ],
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def risk_max_choices_menu(slot_id: str, risk_type: RiskType) -> InlineKeyboardMarkup:
        """Choix du montant de risque max selon le type."""
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []
        profiles = get_fixed_profiles() if risk_type == RiskType.FIXED else get_percentage_profiles()
        for r in profiles:
            if r.custom:
                continue
            row.append(
                InlineKeyboardButton(
                    f"{r.label}",
                    callback_data=f"cfg_set:{slot_id}:risk_val:{r.value}",
                )
            )
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)
        buttons.append([
            InlineKeyboardButton("✏️ Valeur personnalisée", callback_data=f"cfg_prompt:{slot_id}:risk_val")
        ])
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def leverage_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix du levier max."""
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []
        for lev in LEVERAGE_PROFILES:
            if lev.custom:
                continue
            row.append(
                InlineKeyboardButton(
                    f"{lev.label}",
                    callback_data=f"cfg_set:{slot_id}:leverage:{lev.value}",
                )
            )
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)
        buttons.append([
            InlineKeyboardButton("✏️ Valeur personnalisée", callback_data=f"cfg_prompt:{slot_id}:leverage")
        ])
        buttons.append([InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}")])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def max_positions_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix du nombre max de positions simultanées."""
        buttons = [
            [
                InlineKeyboardButton("1 position", callback_data=f"cfg_set:{slot_id}:max_pos:1"),
                InlineKeyboardButton("2 positions", callback_data=f"cfg_set:{slot_id}:max_pos:2"),
                InlineKeyboardButton("3 positions", callback_data=f"cfg_set:{slot_id}:max_pos:3"),
            ],
            [
                InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}"),
            ],
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def max_trades_choices_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Choix du quota max de trades cumulés pour un slot."""
        buttons = [
            [
                InlineKeyboardButton("∞ Illimité", callback_data=f"cfg_set:{slot_id}:max_trades:none"),
                InlineKeyboardButton("1 trade", callback_data=f"cfg_set:{slot_id}:max_trades:1"),
                InlineKeyboardButton("3 trades", callback_data=f"cfg_set:{slot_id}:max_trades:3"),
            ],
            [
                InlineKeyboardButton("5 trades", callback_data=f"cfg_set:{slot_id}:max_trades:5"),
                InlineKeyboardButton("10 trades", callback_data=f"cfg_set:{slot_id}:max_trades:10"),
                InlineKeyboardButton("20 trades", callback_data=f"cfg_set:{slot_id}:max_trades:20"),
            ],
            [
                InlineKeyboardButton("50 trades", callback_data=f"cfg_set:{slot_id}:max_trades:50"),
                InlineKeyboardButton("100 trades", callback_data=f"cfg_set:{slot_id}:max_trades:100"),
            ],
            [
                InlineKeyboardButton("✏️ Valeur personnalisée", callback_data=f"cfg_prompt:{slot_id}:max_trades"),
            ],
            [
                InlineKeyboardButton("🔙 Annuler / Retour Slot", callback_data=f"cfg_slot:{slot_id}"),
            ],
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def prompt_cancel_menu(slot_id: str) -> InlineKeyboardMarkup:
        """Menu de retour lors d'une saisie texte personnalisée."""
        buttons = [
            [
                InlineKeyboardButton("🔙 Annuler la saisie / Retour Slot", callback_data=f"cfg_slot:{slot_id}"),
            ],
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def confirmation_menu(slot_id: str, is_live: bool = False) -> InlineKeyboardMarkup:
        """Menu de confirmation de sauvegarde des modifications."""
        buttons = [
            [
                InlineKeyboardButton("✅ Confirmer la sauvegarde", callback_data=f"cfg_save:{slot_id}"),
                InlineKeyboardButton("❌ Annuler", callback_data=f"cfg_cancel:{slot_id}"),
            ],
            [
                InlineKeyboardButton("✏️ Modifier un autre paramètre", callback_data=f"cfg_slot:{slot_id}"),
            ],
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def capital_menu(view_mode: str | bool = "all") -> InlineKeyboardMarkup:
        """
        Menu d'actions pour le rapport de capital Mini-Stark.
        Supporte exclusivement :
        - view_mode = "all" (vue PAPER 3 comptes + OKX DEMO séparés ; LIVE verrouillé)
        - view_mode = "paper" (vue filtrée PAPER)
        - view_mode = "demo" (vue filtrée OKX DEMO)
        """
        if isinstance(view_mode, bool):
            view_mode = "demo"
        if view_mode not in ("all", "paper", "demo"):
            view_mode = "all"

        buttons: list[list[InlineKeyboardButton]] = []
        if view_mode == "all":
            buttons.append([
                InlineKeyboardButton("🔄 Actualiser", callback_data="capital_refresh:all"),
            ])
            buttons.append([
                InlineKeyboardButton("📝 Mode PAPER", callback_data="capital_view:paper"),
                InlineKeyboardButton("🧪 Mode DEMO", callback_data="capital_view:demo"),
            ])
        elif view_mode == "paper":
            buttons.append([
                InlineKeyboardButton("🔄 Actualiser", callback_data="capital_refresh:paper"),
                InlineKeyboardButton("📊 Vue Globale", callback_data="capital_view:all"),
            ])
            buttons.append([
                InlineKeyboardButton("🧪 Mode DEMO", callback_data="capital_view:demo"),
            ])
        else:  # demo
            buttons.append([
                InlineKeyboardButton("🔄 Actualiser", callback_data="capital_refresh:demo"),
                InlineKeyboardButton("📊 Vue Globale", callback_data="capital_view:all"),
            ])
            buttons.append([
                InlineKeyboardButton("📝 Mode PAPER", callback_data="capital_view:paper"),
            ])

        buttons.append([
            InlineKeyboardButton("⬅️ Retour Dashboard", callback_data="dash_home"),
        ])
        return InlineKeyboardMarkup(buttons)

    # ==========================================================
    # DASHBOARD & NAVIGATION PRINCIPALE
    # ==========================================================

    @staticmethod
    def dashboard_menu() -> InlineKeyboardMarkup:
        """
        Menu principal interactif Mini-Stark simplifié (mobile-first, LIVE verrouillé).
        """
        buttons = [
            [
                InlineKeyboardButton("📊 Dashboard", callback_data="dash_home"),
                InlineKeyboardButton("📈 Statistiques", callback_data="dash_stats"),
            ],
            [
                InlineKeyboardButton("📝 Paper Trading", callback_data="dash_env:paper"),
                InlineKeyboardButton("🧪 OKX Demo", callback_data="dash_env:demo"),
            ],
            [
                InlineKeyboardButton("⚙️ Paramètres", callback_data="dash_settings"),
                InlineKeyboardButton("🔄 Actualiser l'état / Flux", callback_data="dash_streams"),
            ],
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def environment_dashboard_menu(env_code: str) -> InlineKeyboardMarkup:
        """Navigation strictement isolée pour un environnement (paper ou demo)."""
        env_norm = env_code.lower()
        if env_norm not in ("paper", "demo"):
            env_norm = "paper"
        env_label = "Paper" if env_norm == "paper" else "Demo"
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton(f"🎯 Slots {env_label}", callback_data=f"dash_slots_env:{env_norm}"),
                InlineKeyboardButton(f"⚙️ Config {env_label}", callback_data=f"cfg_env:{env_norm}"),
            ],
            [
                InlineKeyboardButton(f"📈 Stats {env_label}", callback_data=f"dash_stats_env:{env_norm}"),
                InlineKeyboardButton(f"💼 Positions {env_label}", callback_data=f"dash_positions:{env_norm}"),
            ],
            [
                InlineKeyboardButton("🔄 Actualiser", callback_data=f"dash_env:{env_norm}"),
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ],
        ])

    @staticmethod
    def statistics_menu(env_code: str | None = None) -> InlineKeyboardMarkup:
        """Menu Statistiques (global ou strictement isolé à paper / demo)."""
        if env_code in ("paper", "demo"):
            env_label = "Paper" if env_code == "paper" else "Demo"
            return InlineKeyboardMarkup([
                [
                    InlineKeyboardButton(f"🔄 Actualiser", callback_data=f"dash_stats_env:{env_code}"),
                    InlineKeyboardButton(f"🔙 {env_label}", callback_data=f"dash_env:{env_code}"),
                ],
                [
                    InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
                ],
            ])
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("📝 Stats Paper", callback_data="dash_stats_env:paper"),
                InlineKeyboardButton("🧪 Stats Demo", callback_data="dash_stats_env:demo"),
            ],
            [
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ],
        ])

    @staticmethod
    def settings_menu() -> InlineKeyboardMarkup:
        """Menu Paramètres système simplifié."""
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🩺 Santé", callback_data="dash_health"),
                InlineKeyboardButton("📡 Flux OKX", callback_data="dash_streams"),
            ],
            [
                InlineKeyboardButton("🛑 Emergency Stop", callback_data="dash_emerg_prompt"),
            ],
            [
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ],
        ])

    @staticmethod
    def slots_env_menu(demo_active: int = 0, live_active: int = 0, paper_active: int = 0) -> InlineKeyboardMarkup:
        """
        Sélection de l'environnement Mini-Stark : 3 slots PAPER / 3 slots OKX DEMO (LIVE verrouillé).
        """
        buttons = [
            [
                InlineKeyboardButton(f"📝 PAPER ({paper_active}/3 actifs)", callback_data="dash_slots_env:paper"),
                InlineKeyboardButton(f"🧪 DEMO ({demo_active}/3 actifs)", callback_data="dash_slots_env:demo"),
            ],
            [
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ],
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def slots_list_menu(slots: list[Any], states_dict: dict[str, Any], env_name: str) -> InlineKeyboardMarkup:
        """
        Grille de sélection des slots d'un environnement avec statut visuel.
        """
        buttons: list[list[InlineKeyboardButton]] = []
        row: list[InlineKeyboardButton] = []

        icon_map = {
            "RUNNING": "🟢",
            "WAITING_DATA": "🟡",
            "PAUSED": "⏸️",
            "STOPPED": "🔴",
            "ERROR": "⚠️",
            "UNCONFIGURED": "⚪",
        }

        for slot in slots:
            st = states_dict.get(slot.slot_id, "UNCONFIGURED")
            st_val = getattr(st, "value", str(st)).upper()
            icon = icon_map.get(st_val, "⚪")
            label = f"{icon} {slot.slot_id}"
            row.append(InlineKeyboardButton(label, callback_data=f"dash_slot:{slot.slot_id}"))
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)

        env_label = "Paper" if env_name == "paper" else ("Demo" if env_name == "demo" else "Environnements")
        back_cb = f"dash_env:{env_name}" if env_name in ("paper", "demo") else "dash_slots"
        buttons.append([
            InlineKeyboardButton("🔄 Actualiser", callback_data=f"dash_slots_env:{env_name}"),
            InlineKeyboardButton(f"🔙 {env_label}", callback_data=back_cb),
        ])
        buttons.append([
            InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
        ])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def slot_detail_menu(slot_id: str, state: Any, is_live: bool = False) -> InlineKeyboardMarkup:
        """
        Fiche d'action d'un slot spécifique.
        """
        env_code = "paper" if slot_id.startswith("paper-") else ("live" if is_live else "demo")
        env_stats_label = "Stats Paper" if env_code == "paper" else "Stats Demo"
        st_val = getattr(state, "value", str(state)).upper() if state is not None else "UNCONFIGURED"
        buttons: list[list[InlineKeyboardButton]] = [
            [
                InlineKeyboardButton("⚙️ Configurer", callback_data=f"cfg_slot:{slot_id}"),
                InlineKeyboardButton("📊 Position", callback_data=f"dash_slot_pos:{slot_id}"),
            ],
            [
                InlineKeyboardButton(f"📈 {env_stats_label}", callback_data=f"dash_stats_env:{env_code}"),
                InlineKeyboardButton("📡 Streams", callback_data="dash_streams"),
            ],
        ]

        action_row: list[InlineKeyboardButton] = []
        if st_val in ("RUNNING", "WAITING_DATA"):
            action_row.append(InlineKeyboardButton("⏸️ Pause", callback_data=f"dash_slot_act:{slot_id}:pause"))
            action_row.append(InlineKeyboardButton("⏹️ Stop", callback_data=f"dash_slot_act:{slot_id}:stop"))
        elif st_val == "PAUSED":
            action_row.append(InlineKeyboardButton("▶️ Reprendre", callback_data=f"dash_slot_act:{slot_id}:start"))
            action_row.append(InlineKeyboardButton("⏹️ Stop", callback_data=f"dash_slot_act:{slot_id}:stop"))
        elif st_val == "STOP_PENDING":
            action_row.append(InlineKeyboardButton("⏳ Arrêt en cours (TP/SL)", callback_data=f"dash_slot:{slot_id}"))
        else:
            action_row.append(InlineKeyboardButton("▶️ Démarrer", callback_data=f"dash_slot_act:{slot_id}:start"))
        buttons.append(action_row)

        buttons.append([
            InlineKeyboardButton("🔄 Actualiser", callback_data=f"dash_slot:{slot_id}"),
            InlineKeyboardButton("🔙 Liste Slots", callback_data=f"dash_slots_env:{env_code}"),
        ])
        buttons.append([
            InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
        ])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def slot_action_confirm_menu(slot_id: str, action: str, is_live: bool = False) -> InlineKeyboardMarkup:
        """
        Confirmation avant action d'état sur un slot (Start, Pause, Stop).
        """
        confirm_btn = (
            InlineKeyboardButton(f"⚠️ CONFIRMER {action.upper()}", callback_data=f"dash_slot_confirm:{slot_id}:{action}")
            if is_live
            else InlineKeyboardButton(f"✅ Confirmer {action.upper()}", callback_data=f"dash_slot_confirm:{slot_id}:{action}")
        )
        buttons = [
            [
                confirm_btn,
                InlineKeyboardButton("❌ Annuler", callback_data=f"dash_slot:{slot_id}"),
            ]
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def positions_menu(positions: list[Any], filter_env: str = "all") -> InlineKeyboardMarkup:
        """
        Menu des positions ouvertes strictement isolé lorsqu'un contexte paper/demo est actif.
        """
        env_norm = filter_env.lower()
        buttons: list[list[InlineKeyboardButton]] = []
        if env_norm not in ("paper", "demo"):
            buttons.append([
                InlineKeyboardButton("📝 PAPER", callback_data="dash_positions:paper"),
                InlineKeyboardButton("🧪 OKX DEMO", callback_data="dash_positions:demo"),
            ])

        for p in positions:
            slot_obj = getattr(p, "slot", None)
            slot_id = getattr(slot_obj, "slot_id", None) or getattr(p, "slot_id", "N/A")
            symbol = getattr(p, "symbol", "N/A")
            env_val = getattr(p, "environment", None) or getattr(slot_obj, "trading_mode", None)
            if env_val != TradingEnvironment.PAPER:
                buttons.append([
                    InlineKeyboardButton(f"❌ Fermer {symbol} ({slot_id})", callback_data=f"dash_pos_close_prompt:{slot_id}:{symbol}")
                ])

        if env_norm in ("paper", "demo"):
            back_label = "🔙 Paper Trading" if env_norm == "paper" else "🔙 OKX Demo"
            buttons.append([
                InlineKeyboardButton("🔄 Actualiser", callback_data=f"dash_positions:{env_norm}"),
                InlineKeyboardButton(back_label, callback_data=f"dash_env:{env_norm}"),
            ])
        else:
            buttons.append([
                InlineKeyboardButton("🔄 Actualiser", callback_data=f"dash_positions:{filter_env}"),
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ])
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def position_close_confirm_menu(slot_id: str, symbol: str, is_live: bool = False) -> InlineKeyboardMarkup:
        """
        Confirmation de fermeture manuelle de position avec retour contextuel Paper / Demo.
        """
        cancel_env = "paper" if slot_id.startswith("paper-") else "demo"
        confirm_btn = (
            InlineKeyboardButton("🔴 CONFIRMER FERMETURE LIVE", callback_data=f"dash_pos_close_confirm:{slot_id}:{symbol}")
            if is_live
            else InlineKeyboardButton("✅ Confirmer la fermeture", callback_data=f"dash_pos_close_confirm:{slot_id}:{symbol}")
        )
        buttons = [
            [
                confirm_btn,
                InlineKeyboardButton("❌ Annuler", callback_data=f"dash_positions:{cancel_env}"),
            ]
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def emergency_stop_confirm_menu() -> InlineKeyboardMarkup:
        """
        Confirmation de l'Emergency Stop.
        """
        buttons = [
            [
                InlineKeyboardButton("🛑 OUI, ARRÊTER TOUS LES SLOTS", callback_data="dash_emerg_confirm"),
            ],
            [
                InlineKeyboardButton("❌ Annuler / Retour", callback_data="dash_home"),
            ]
        ]
        return InlineKeyboardMarkup(buttons)

    @staticmethod
    def signals_menu() -> InlineKeyboardMarkup:
        """
        Clavier pour la vue des signaux récents.
        """
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔄 Actualiser", callback_data="dash_signals"),
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ]
        ])

    @staticmethod
    def trades_menu(period: str = "today") -> InlineKeyboardMarkup:
        """
        Clavier pour l'historique des trades.
        """
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("📅 Aujourd'hui", callback_data="dash_trades:today"),
                InlineKeyboardButton("📆 7 Jours", callback_data="dash_trades:week"),
                InlineKeyboardButton("📊 30 Jours", callback_data="dash_trades:month"),
            ],
            [
                InlineKeyboardButton("🔄 Actualiser", callback_data=f"dash_trades:{period}"),
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ]
        ])

    @staticmethod
    def health_menu() -> InlineKeyboardMarkup:
        """
        Clavier pour le diagnostic de santé.
        """
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔄 Actualiser", callback_data="dash_health"),
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ]
        ])

    @staticmethod
    def back_to_dashboard_menu() -> InlineKeyboardMarkup:
        """
        Clavier simple de retour au dashboard.
        """
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🏠 Menu Principal", callback_data="dash_home"),
            ]
        ])