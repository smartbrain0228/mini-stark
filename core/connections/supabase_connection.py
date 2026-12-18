from __future__ import annotations

from storage.supabase import SupabaseManager


class SupabaseConnection:
    """
    Vérifie l'état de la connexion Supabase.

    Responsabilités :
    - Vérifier que Supabase est accessible.
    """

    def __init__(
        self,
        *,
        supabase: SupabaseManager,
    ) -> None:

        self._supabase = supabase

    async def check(self) -> bool:
        """
        Vérifie que Supabase est accessible.
        """

        try:

            (
                self._supabase.client
                .table("signals")
                .select("id")
                .limit(1)
                .execute()
            )

            return True

        except Exception:
            return False