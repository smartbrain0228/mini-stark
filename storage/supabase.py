from __future__ import annotations

import asyncio
from typing import Any

from supabase import (
    Client,
    create_client,
)

from config.settings import (
    SUPABASE_KEY,
    SUPABASE_URL,
)


class SupabaseManager:
    """
    Gère la connexion à Supabase.

    Une seule connexion est créée
    puis réutilisée par tout le projet.
    """

    def __init__(self) -> None:

        self._client: Client | None = None

    async def connect(
        self,
    ) -> None:
        """
        Initialise la connexion à Supabase.

        Si la connexion existe déjà,
        aucun nouveau client n'est créé.
        """

        if self._client is not None:
            return

        self._client = create_client(
            SUPABASE_URL,
            SUPABASE_KEY,
        )

    async def disconnect(
        self,
    ) -> None:
        """
        Libère la connexion.

        Le SDK Supabase ne nécessite
        actuellement aucune fermeture
        explicite.

        Cette méthode prépare les
        futures évolutions.
        """

        self._client = None

    @property
    def is_connected(
        self,
    ) -> bool:
        """
        Indique si Supabase est connecté.
        """

        return self._client is not None

    async def health_check(
        self,
    ) -> bool:
        """
        Vérifie que Supabase est accessible.
        """

        if not self.is_connected:
            return False

        try:
            query = (
                self.client
                .table("signals")
                .select("id")
                .limit(1)
            )
            await asyncio.to_thread(query.execute)
            return True

        except Exception:

            return False

    @property
    def client(
        self,
    ) -> Client:
        """
        Retourne le client Supabase.

        La connexion doit avoir été
        initialisée via connect().
        """

        if self._client is None:

            raise RuntimeError(
                "Supabase n'est pas connecté. "
                "Appelez SUPABASE.connect() "
                "avant d'utiliser le client."
            )

        return self._client


SUPABASE = SupabaseManager()