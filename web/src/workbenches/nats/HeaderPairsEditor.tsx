import type { Dispatch, SetStateAction } from "react";
import { Plus, X } from "lucide-react";
import { Button, IconButton } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { HeaderPair } from "./types";

interface HeaderPairsEditorProps {
  pairs: HeaderPair[];
  setPairs: Dispatch<SetStateAction<HeaderPair[]>>;
}

export function HeaderPairsEditor({ pairs, setPairs }: HeaderPairsEditorProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  return (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-center justify-between">
        <span className="text-[12px] font-medium text-muted">{wt("headers.title")}</span>
        <Button
          type="button"
          size="xs"
          variant="subtle"
          onClick={() =>
            setPairs((prev) => [...prev, { id: Date.now() + Math.random(), key: "", value: "" }])
          }
        >
          <Plus className="w-3 h-3" />
          <span>{wt("headers.add")}</span>
        </Button>
      </div>
      {pairs.length === 0 ? (
        <div className="text-[11.5px] text-faint font-mono px-2.5 py-2 border border-dashed border-line rounded-[7px]">
          {wt("headers.empty")}
        </div>
      ) : (
        <div className="flex flex-col gap-1.5">
          {pairs.map((pair) => (
            <div key={pair.id} className="flex items-center gap-1.5">
              <input
                type="text"
                value={pair.key}
                onChange={(e) =>
                  setPairs((prev) =>
                    prev.map((p) => (p.id === pair.id ? { ...p, key: e.target.value } : p)),
                  )
                }
                placeholder={wt("headers.keyPlaceholder")}
                className="field-input font-mono w-[42%] h-7 !py-0 !px-2 text-[12px]"
              />
              <input
                type="text"
                value={pair.value}
                onChange={(e) =>
                  setPairs((prev) =>
                    prev.map((p) => (p.id === pair.id ? { ...p, value: e.target.value } : p)),
                  )
                }
                placeholder={t("common.value")}
                className="field-input font-mono flex-1 h-7 !py-0 !px-2 text-[12px]"
              />
              <IconButton
                type="button"
                subtle
                onClick={() => setPairs((prev) => prev.filter((p) => p.id !== pair.id))}
                title={wt("headers.remove")}
                aria-label={wt("headers.remove")}
              >
                <X className="w-3.5 h-3.5" />
              </IconButton>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
