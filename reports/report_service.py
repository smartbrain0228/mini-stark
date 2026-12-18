"""
reports/report_service.py

Service chargé de générer et d'envoyer
les rapports de session.
"""

from __future__ import annotations

from .session_statistics import SessionStatistics
from .session_report import SessionReport


class ReportService:
    """
    Génère et envoie les rapports de session.
    """

    def __init__(self, telegram_service):
        self.telegram_service = telegram_service

    def send_session_report(self, statistics: SessionStatistics) -> None:
        """
        Génère et envoie le rapport d'une session.
        """

        report = SessionReport(statistics)

        message = report.build()

        self.telegram_service.send_message(message)

    def send_all_session_reports(
        self,
        sessions: list[SessionStatistics],
    ) -> None:
        """
        Envoie les rapports de toutes les sessions.
        """

        for statistics in sessions:
            self.send_session_report(statistics)