interface EngineLogoProps {
  type: string;
  size?: number;
  className?: string;
}

/**
 * Crisp inline official-style brand SVG logos for each supported and planned middleware.
 * Zero external network fetches; renders cleanly in both Porcelain Light and Carbon Dark.
 */
export function EngineLogo({ type, size = 20, className = "" }: EngineLogoProps) {
  const key = type.toLowerCase();
  const baseProps = {
    width: size,
    height: size,
    viewBox: "0 0 24 24",
    fill: "none",
    xmlns: "http://www.w3.org/2000/svg",
    className: `shrink-0 ${className}`.trim(),
    "aria-hidden": true as const,
  };

  switch (key) {
    case "redis":
      // Classic Redis stacked isometric cube mark
      return (
        <svg {...baseProps}>
          <path d="M12 16.4L3 12.6V15.4L12 19.2L21 15.4V12.6L12 16.4Z" fill="#A41E11" />
          <path d="M12 13L3 9.2V12L12 15.8L21 12V9.2L12 13Z" fill="#C6302B" />
          <path d="M12 4.4L3 8.2L12 12L21 8.2L12 4.4Z" fill="#E33E33" />
          <ellipse cx="12" cy="7.2" rx="1.5" ry="0.85" fill="#FFFFFF" />
          <path d="M15.4 8.2L17.4 7.4L17.6 8.9L15.4 8.2Z" fill="#FFFFFF" />
          <path d="M7.6 8.3L9.3 7.6L10.3 8.4L8.6 9.1L7.6 8.3Z" fill="#FFFFFF" />
          <circle cx="12" cy="9.9" r="0.8" fill="#FFFFFF" />
        </svg>
      );

    case "kafka":
      // Official Apache Kafka connected-node stream emblem (adapts to light/dark ink)
      return (
        <svg {...baseProps}>
          <g stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
            <line x1="9" y1="6.4" x2="9" y2="9.4" />
            <line x1="9" y1="14.6" x2="9" y2="17.6" />
            <line x1="11.3" y1="10.7" x2="14.7" y2="8.8" />
            <line x1="11.3" y1="13.3" x2="14.7" y2="15.2" />
            <circle cx="9" cy="4.4" r="2" />
            <circle cx="9" cy="12" r="2.6" />
            <circle cx="9" cy="19.6" r="2" />
            <circle cx="16.6" cy="7.8" r="2" />
            <circle cx="16.6" cy="16.2" r="2" />
          </g>
        </svg>
      );

    case "es":
    case "elasticsearch":
      // Official Elasticsearch 3-band sphere mark
      return (
        <svg {...baseProps}>
          <path
            d="M4.6 8.4C5.9 5.5 8.7 3.5 12 3.5C15.1 3.5 17.8 5.2 19.2 7.8H10.8C8.3 7.8 6.1 8.1 4.6 8.4Z"
            fill="#FEC514"
          />
          <path
            d="M3.5 12C3.5 10.9 3.7 9.9 4.1 9H15.2C16.7 9 18 10.3 18 11.8C18 13.3 16.7 14.6 15.2 14.6H4.1C3.7 13.8 3.5 12.9 3.5 12Z"
            fill="#00BFB3"
          />
          <path
            d="M4.6 15.6C6.1 15.9 8.3 16.2 10.8 16.2H19.2C17.8 18.8 15.1 20.5 12 20.5C8.7 20.5 5.9 18.5 4.6 15.6Z"
            fill="#0077CC"
          />
          <path
            d="M17.2 8.2C19.2 8.7 20.5 10.2 20.5 12C20.5 13.8 19.2 15.3 17.2 15.8C18.1 14.8 18.6 13.5 18.6 12C18.6 10.5 18.1 9.2 17.2 8.2Z"
            fill="#343741"
            opacity="0.35"
          />
        </svg>
      );

    case "mongo":
    case "mongodb":
      // Official MongoDB green leaf mark
      return (
        <svg {...baseProps}>
          <path
            d="M12.3 2.6C12.3 2.6 17.6 6.8 17.6 12.6C17.6 16.6 14.7 19.3 12.6 20.2L12.3 21.8H11.7L11.4 20.2C9.3 19.3 6.4 16.6 6.4 12.6C6.4 6.8 11.7 2.6 11.7 2.6C11.9 2.4 12.1 2.4 12.3 2.6Z"
            fill="#13AA52"
          />
          <path
            d="M12 2.5C12.1 2.5 12.2 2.5 12.3 2.6C12.3 2.6 17.6 6.8 17.6 12.6C17.6 16.6 14.7 19.3 12.6 20.2L12.3 21.8H12V2.5Z"
            fill="#00ED64"
            opacity="0.55"
          />
          <path d="M12 7.5V20.4" stroke="#ECFDF5" strokeWidth="1.2" strokeLinecap="round" />
        </svg>
      );

    case "s3":
      // Official Amazon S3 isometric bucket mark
      return (
        <svg {...baseProps}>
          <path d="M5 7.2L6.8 18.8C6.9 19.6 9.1 20.5 12 20.5C14.9 20.5 17.1 19.6 17.2 18.8L19 7.2H5Z" fill="#E25444" />
          <path d="M12 7.2H19L17.2 18.8C17.1 19.6 14.9 20.5 12 20.5V7.2Z" fill="#B93829" />
          <ellipse cx="12" cy="7.2" rx="7" ry="2.4" fill="#F27466" />
          <ellipse cx="12" cy="7.2" rx="5.1" ry="1.4" fill="#8C261B" />
          <path
            d="M7.6 10.6C8.8 13.6 10.4 15.2 12 15.2C13.6 15.2 15.2 13.6 16.4 10.6"
            stroke="#FFF5F5"
            strokeWidth="1.4"
            strokeLinecap="round"
          />
        </svg>
      );

    case "mqtt":
      // Official MQTT radiating signal badge mark
      return (
        <svg {...baseProps}>
          <rect x="3" y="3" width="18" height="18" rx="4" fill="#660066" />
          <path
            d="M7 17H9.6C9.6 15.6 8.4 14.4 7 14.4V17Z"
            fill="#FFFFFF"
          />
          <path
            d="M7 11.4C10.1 11.4 12.6 13.9 12.6 17"
            stroke="#FFFFFF"
            strokeWidth="1.9"
            strokeLinecap="round"
          />
          <path
            d="M7 7.6C12.2 7.6 16.4 11.8 16.4 17"
            stroke="#FFFFFF"
            strokeWidth="1.9"
            strokeLinecap="round"
          />
        </svg>
      );

    case "smtp":
    case "mail":
      // Crisp SMTP mail catcher envelope mark with cyan-teal accent fold
      return (
        <svg {...baseProps}>
          <rect x="2.8" y="5" width="18.4" height="14" rx="2.6" fill="#0891B2" />
          <path
            d="M4.2 6.8L12 12.6L19.8 6.8"
            stroke="#FFFFFF"
            strokeWidth="1.8"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
          <path
            d="M4.6 17.2L9.2 12.8M19.4 17.2L14.8 12.8"
            stroke="#CCFBF1"
            strokeWidth="1.3"
            strokeLinecap="round"
            opacity="0.75"
          />
        </svg>
      );

    case "webhook":
      // Clean geometric webhook trio-node mark on rose accent badge
      return (
        <svg {...baseProps}>
          <rect x="3" y="3" width="18" height="18" rx="4.2" fill="#E11D48" />
          <path
            d="M12 7.5V11.2M12 11.2L8.4 15.2M12 11.2L15.6 15.2"
            stroke="#FFE4E6"
            strokeWidth="1.7"
            strokeLinecap="round"
          />
          <circle cx="12" cy="7.4" r="2.1" fill="#FFFFFF" />
          <circle cx="8.2" cy="15.5" r="2.1" fill="#FFFFFF" />
          <circle cx="15.8" cy="15.5" r="2.1" fill="#FFFFFF" />
        </svg>
      );

    case "llmproxy":
      // Clean cassette/replay twin-arrow badge on teal-emerald accent
      return (
        <svg {...baseProps}>
          <rect x="3" y="3" width="18" height="18" rx="4.2" fill="#0D9488" />
          <path
            d="M7.5 9.5H15.5L13.2 7.2M16.5 14.5H8.5L10.8 16.8"
            stroke="#FFFFFF"
            strokeWidth="1.8"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </svg>
      );

    case "livekit":
      // Clean LiveKit geometric broadcast-matrix emblem on cyan-indigo badge
      return (
        <svg {...baseProps}>
          <rect x="3" y="3" width="18" height="18" rx="4.2" fill="#1D4ED8" />
          <rect x="6.8" y="6.8" width="2.8" height="10.4" rx="0.8" fill="#FFFFFF" />
          <rect x="10.8" y="14.4" width="6.4" height="2.8" rx="0.8" fill="#FFFFFF" />
          <rect x="11.2" y="10.2" width="2.6" height="2.6" rx="0.6" fill="#93C5FD" />
          <rect x="14.6" y="6.8" width="2.6" height="2.6" rx="0.6" fill="#38BDF8" />
        </svg>
      );

    case "rabbitmq":
    case "amqp":
      // Official-style RabbitMQ iconic twin-ear orange block mark
      return (
        <svg {...baseProps}>
          <path
            d="M5.5 3.5H8.5C9.05 3.5 9.5 3.95 9.5 4.5V10H12V4.5C12 3.95 12.45 3.5 13 3.5H16C16.55 3.5 17 3.95 17 4.5V10H18.5C19.6 10 20.5 10.9 20.5 12V18.5C20.5 19.6 19.6 20.5 18.5 20.5H5.5C4.4 20.5 3.5 19.6 3.5 18.5V4.5C3.5 3.95 3.95 3.5 4.5 3.5H5.5Z"
            fill="#FF6600"
          />
          <rect x="13.8" y="13.5" width="3.4" height="3.4" rx="0.9" fill="#FFFFFF" />
        </svg>
      );

    case "nats":
      // Official-style NATS split geometric blue/green messaging bubble mark
      return (
        <svg {...baseProps}>
          <path
            d="M3.5 4.8C3.5 4.08 4.08 3.5 4.8 3.5H19.2C19.92 3.5 20.5 4.08 20.5 4.8V16.2C20.5 16.92 19.92 17.5 19.2 17.5H15.4L12.4 20.8V17.5H4.8C4.08 17.5 3.5 16.92 3.5 16.2V4.8Z"
            fill="#27AAE1"
          />
          <path
            d="M12 3.5H19.2C19.92 3.5 20.5 4.08 20.5 4.8V16.2C20.5 16.92 19.92 17.5 19.2 17.5H15.4L12.4 20.8V17.5H12V3.5Z"
            fill="#34A574"
          />
          <path
            d="M7.6 14V7.2H9.6L14.4 11.7V7.2H16.4V14H14.5L9.6 9.4V14H7.6Z"
            fill="#FFFFFF"
          />
        </svg>
      );

    case "nacos":
    case "registry":
      // Clean Nacos geometric N-ribbon emblem on sky-blue badge
      return (
        <svg {...baseProps}>
          <rect x="3" y="3" width="18" height="18" rx="4.2" fill="#0369A1" />
          <path
            d="M7.2 16.5V7.5H9.4L14.6 13.3V7.5H16.8V16.5H14.6L9.4 10.7V16.5H7.2Z"
            fill="#FFFFFF"
          />
          <circle cx="15.7" cy="7.5" r="1.4" fill="#38BDF8" />
        </svg>
      );

    case "otlp":
    case "observability":
      // OpenTelemetry-inspired dual-tone telescope / telemetry signal mark
      return (
        <svg {...baseProps}>
          <path
            d="M12.6 4.2L19.4 11L17.4 13L10.6 6.2L12.6 4.2Z"
            fill="#4F46E5"
          />
          <path
            d="M8.8 8.4L15.2 14.8L11.6 17.2L6.4 12L8.8 8.4Z"
            fill="#F5A800"
          />
          <circle cx="7.4" cy="16.8" r="2.6" stroke="#4F46E5" strokeWidth="1.9" fill="#FFFFFF" />
          <path
            d="M14.2 16.8H19.5"
            stroke="#4F46E5"
            strokeWidth="1.8"
            strokeLinecap="round"
          />
        </svg>
      );

    case "postgres":
    case "postgresql":
      // PostgreSQL elephant mark
      return (
        <svg {...baseProps}>
          <path
            d="M17.2 6.4C15.9 5.3 14.2 5 12.7 5.5C11.4 4.8 9.2 4.8 7.7 5.8C5.6 7.2 4.8 10.2 5.7 13.1C6.2 14.8 7.4 16.5 9.1 17.2C9.5 17.4 10 17.2 10.1 16.7L10.4 15.1C11.1 15.4 12 15.5 12.9 15.4C13 17.4 13.2 19.2 14.6 19.6C15.9 20 17.1 18.8 17.2 17.3C17.2 16.7 16.8 16.3 16.3 16.3C15.8 16.3 15.6 16.9 15.3 17.1C14.7 17.3 14.5 16.3 14.5 15C16.7 14.1 18.5 12.1 18.7 9.6C18.8 8.3 18.3 7.2 17.2 6.4Z"
            fill="#336791"
          />
          <circle cx="14.2" cy="9.2" r="0.9" fill="#FFFFFF" />
        </svg>
      );

    case "mysql":
      // MySQL clean emblem
      return (
        <svg {...baseProps}>
          <path
            d="M4.5 15.8C6.6 11.6 10.1 6.8 14.7 6.3C16.8 6.1 18.6 7.1 19.3 8.8C17.9 8.7 16.7 9.4 16 10.6C17.4 10.6 18.6 11.4 19.5 12.7C17.7 12.6 16.2 13.4 15.2 14.8C13.8 13 11.8 12.4 9.7 13.3C7.9 14 6.5 15.6 5.6 17.5L4.5 15.8Z"
            fill="#00758F"
          />
          <path d="M5 18.3H19" stroke="#F29111" strokeWidth="1.8" strokeLinecap="round" />
        </svg>
      );

    case "vector":
    case "qdrant":
      // Geometric isometric vector cube emblem
      return (
        <svg {...baseProps}>
          <path d="M12 3.2L19.6 7.6V16.4L12 20.8L4.4 16.4V7.6L12 3.2Z" stroke="#E11D48" strokeWidth="1.8" fill="#E11D48" fillOpacity="0.12" />
          <path d="M12 7.2L16.2 9.6V14.4L12 16.8L7.8 14.4V9.6L12 7.2Z" fill="#E11D48" />
          <path d="M12 12L19.6 7.6M12 12L4.4 7.6M12 12V20.8" stroke="#E11D48" strokeWidth="1.4" />
        </svg>
      );

    default:
      return (
        <svg {...baseProps}>
          <rect x="4" y="4" width="16" height="16" rx="4" stroke="currentColor" strokeWidth="1.8" />
          <circle cx="12" cy="12" r="3" fill="currentColor" />
        </svg>
      );
  }
}
