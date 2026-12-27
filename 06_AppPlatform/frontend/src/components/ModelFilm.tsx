import { useRef, useState, type ReactElement } from "react";
import { filmSource } from "../utils/openingFilm";

interface Props {
  brand: string;
  model: string;
  powertrain: string | null;
}

export function ModelFilm({ brand, model, powertrain }: Props): ReactElement | null {
  const modal = useRef<HTMLDialogElement>(null);
  const video = useRef<HTMLVideoElement>(null);
  const [failed, setFailed] = useState(false);
  // The other opening cuts are brand films with no verified model identification.
  const name = model.trim().toUpperCase().replace(/[\s-]+/g, "");
  const electric = powertrain ? /^(BEV|EV|Electric)$/i.test(powertrain.trim()) : /E4|EV$/.test(name);
  if (!electric || brand.trim().toUpperCase() !== "OMODA" || !/^(?:OMODA|O)?E?4(?:BEV|EV)?$/.test(name)) return null;

  function open(): void {
    const player = video.current;
    if (!player || !modal.current) return;
    setFailed(false);
    modal.current.showModal();
    player.src = filmSource(player, "omoda-4", true);
    void player.play().catch(() => { /* Native controls allow manual playback. */ });
  }

  return <>
    <button type="button" className="model-film-button" aria-haspopup="dialog" onClick={open}>
      <span aria-hidden="true">▶</span> OMODA 4 film
    </button>
    <dialog className="model-film" ref={modal} aria-label="OMODA 4 film"
      onKeyDown={event => event.stopPropagation()}
      onClose={() => {
        video.current?.pause();
        video.current?.removeAttribute("src");
        video.current?.load();
      }}>
      <div><strong>OMODA 4 · BEV</strong>
        <button type="button" onClick={() => modal.current?.close()}>Close</button>
      </div>
      <video ref={video} playsInline muted controls preload="none" hidden={failed}
        onError={() => setFailed(true)} aria-label="OMODA 4 exterior" />
      {failed && <p role="alert">Film unavailable. Close to return to details.</p>}
    </dialog>
  </>;
}
